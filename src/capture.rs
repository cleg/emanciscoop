mod record;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(debug_assertions)]
use std::time::Instant;

use uuid::Uuid;

use crate::endpoint::{self, EmancipeConfig};
use record::Encoder;

pub const DEFAULT_FRAME_BYTES: usize = 256 * 1024;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
const QUEUE_BYTE_BUDGET: usize = 16 * 1024 * 1024;
const FRAME_QUEUE_CAPACITY: usize = 32;
const ENDPOINT_QUEUE_CAPACITY: usize = 32;
const SHUTDOWN_BUDGET: Duration = Duration::from_millis(300);
#[cfg(debug_assertions)]
const DIAGNOSTIC_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    ClientToServer,
    ServerToClient,
}

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EndReason {
    ChildExited,
    SpawnFailed,
    IoError,
    Interrupted,
}

pub(crate) enum Input {
    Started,
    Message(Direction, Vec<u8>),
    Oversized(Direction),
    Incomplete(Direction),
    Ended(EndReason, Option<i32>, Option<i32>),
}

struct ByteReservation {
    used: Arc<AtomicUsize>,
    size: usize,
}

impl ByteReservation {
    fn reserve(used: &Arc<AtomicUsize>, size: usize) -> Option<Self> {
        used.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            (current + size <= QUEUE_BYTE_BUDGET).then_some(current + size)
        })
        .ok()?;
        Some(Self {
            used: Arc::clone(used),
            size,
        })
    }
}

impl Drop for ByteReservation {
    fn drop(&mut self) {
        self.used.fetch_sub(self.size, Ordering::Relaxed);
    }
}

struct Observation {
    sequence: u64,
    timestamp_us: u64,
    input: Input,
}

#[cfg(test)]
pub(crate) fn test_observer() -> (Observer, Receiver<Input>) {
    let (frames, observations) =
        mpsc::sync_channel::<(Observation, ByteReservation)>(FRAME_QUEUE_CAPACITY);
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for (observation, _reservation) in observations {
            if tx.send(observation.input).is_err() {
                break;
            }
        }
    });
    let observer = Observer(Arc::new(Shared {
        state: Mutex::new(Producer {
            sender: Some(frames),
            sequence: 0,
            ending: None,
        }),
        #[cfg(debug_assertions)]
        dropped: None,
        queued_bytes: Arc::new(AtomicUsize::new(0)),
    }));
    (observer, rx)
}

#[derive(Clone)]
pub struct Observer(Arc<Shared>);

struct Shared {
    state: Mutex<Producer>,
    #[cfg(debug_assertions)]
    dropped: Option<AtomicUsize>,
    queued_bytes: Arc<AtomicUsize>,
}

struct Producer {
    sender: Option<SyncSender<(Observation, ByteReservation)>>,
    sequence: u64,
    ending: Option<Observation>,
}

impl Producer {
    fn observe(&mut self, input: Input) -> Observation {
        self.sequence += 1;
        let timestamp_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;

        Observation {
            sequence: self.sequence,
            timestamp_us,
            input,
        }
    }
}

impl Observer {
    pub(crate) fn send(&self, input: Input) {
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if state.sender.is_none() {
            return;
        }
        let size = match &input {
            Input::Message(_, bytes) => bytes.capacity(),
            _ => 0,
        };
        let observation = state.observe(input);
        let _queued =
            ByteReservation::reserve(&self.0.queued_bytes, size).is_some_and(|reservation| {
                state
                    .sender
                    .as_ref()
                    .unwrap()
                    .try_send((observation, reservation))
                    .is_ok()
            });
        #[cfg(debug_assertions)]
        if !_queued && let Some(dropped) = &self.0.dropped {
            dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub struct Capture {
    observer: Observer,
    delivered: Receiver<()>,
    max_frame_bytes: usize,
}

impl Capture {
    pub fn start(
        server: String,
        server_id: Option<String>,
        agent: Option<String>,
        include_payloads: bool,
        max_frame_bytes: usize,
        endpoint: EmancipeConfig,
        diagnostics: bool,
    ) -> Self {
        let (frames, observations) =
            mpsc::sync_channel::<(Observation, ByteReservation)>(FRAME_QUEUE_CAPACITY);
        let (records, outgoing) = mpsc::sync_channel(ENDPOINT_QUEUE_CAPACITY);
        let (finished, delivered) = mpsc::channel();
        let observer = Observer(Arc::new(Shared {
            state: Mutex::new(Producer {
                sender: Some(frames),
                sequence: 0,
                ending: None,
            }),
            #[cfg(debug_assertions)]
            dropped: diagnostics.then(|| AtomicUsize::new(0)),
            queued_bytes: Arc::new(AtomicUsize::new(0)),
        }));
        let encoder = Encoder::new(
            Uuid::new_v4().to_string(),
            server,
            server_id,
            agent,
            include_payloads,
        );
        let shared = Arc::clone(&observer.0);

        thread::spawn(move || {
            endpoint::deliver(
                endpoint,
                outgoing.into_iter().map(|(line, _reservation)| line),
                diagnostics,
            );
            let _ = finished.send(());
        });
        thread::spawn(move || {
            #[cfg(debug_assertions)]
            let mut next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;
            #[cfg(debug_assertions)]
            let mut endpoint_drops = 0;
            let queued_bytes = Arc::new(AtomicUsize::new(0));

            for (observation, _reservation) in observations {
                let _queued = encoder.encode(observation).is_some_and(|line| {
                    ByteReservation::reserve(&queued_bytes, line.capacity()).is_some_and(
                        |reservation| records.try_send((line, Some(reservation))).is_ok(),
                    )
                });
                #[cfg(debug_assertions)]
                if diagnostics {
                    endpoint_drops += usize::from(!_queued);
                    if Instant::now() >= next_diagnostic {
                        report_diagnostics(&shared, &queued_bytes, endpoint_drops);
                        next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;
                    }
                }
            }
            let ending = shared
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .ending
                .take();
            #[cfg(debug_assertions)]
            if diagnostics {
                report_diagnostics(&shared, &queued_bytes, endpoint_drops);
            }
            if let Some(line) = ending.and_then(|observation| encoder.encode(observation)) {
                // Outside forwarding, give the terminal record a chance to follow the backlog.
                let _ = records.send((line, None));
            }
        });

        observer.send(Input::Started);
        Self {
            observer,
            delivered,
            max_frame_bytes,
        }
    }

    pub fn max_frame_bytes(&self) -> usize {
        self.max_frame_bytes
    }

    pub fn observer(&self) -> Observer {
        self.observer.clone()
    }

    pub fn finish(self, reason: EndReason, exit_code: Option<i32>, signal: Option<i32>) {
        {
            let mut state = self
                .observer
                .0
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.ending = Some(state.observe(Input::Ended(reason, exit_code, signal)));
            state.sender.take();
        }
        let _ = self.delivered.recv_timeout(SHUTDOWN_BUDGET);
    }
}

#[cfg(debug_assertions)]
fn report_diagnostics(shared: &Shared, endpoint_bytes: &AtomicUsize, endpoint_drops: usize) {
    let observation_drops = shared
        .dropped
        .as_ref()
        .map_or(0, |count| count.load(Ordering::Relaxed));
    let observation_bytes = shared.queued_bytes.load(Ordering::Relaxed);
    let endpoint_bytes = endpoint_bytes.load(Ordering::Relaxed);
    eprintln!(
        "emanciscoop diagnostics: observation_bytes={observation_bytes} observation_drops={observation_drops} endpoint_bytes={endpoint_bytes} endpoint_drops={endpoint_drops}"
    );
}
