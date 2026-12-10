mod record;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use uuid::Uuid;

use crate::endpoint::{self, EmancipeConfig};
use record::Encoder;

pub const DEFAULT_FRAME_BYTES: usize = 256 * 1024;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
const QUEUE_BYTE_BUDGET: usize = 16 * 1024 * 1024;
const QUEUE_CAPACITY: usize = 32;
const SHUTDOWN_BUDGET: Duration = Duration::from_millis(300);
#[cfg(debug_assertions)]
const DIAGNOSTIC_INTERVAL: Duration = Duration::from_secs(5);

pub(crate) fn append_bounded(buffer: &mut Vec<u8>, bytes: &[u8], limit: usize) {
    let required = buffer.len() + bytes.len();
    debug_assert!(required <= limit);
    if required > buffer.capacity() {
        let capacity = required.max(buffer.capacity() * 2).min(limit);
        buffer.reserve_exact(capacity - buffer.len());
    }
    buffer.extend_from_slice(bytes);
}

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

struct Recent<T> {
    items: VecDeque<(T, usize)>,
    bytes: usize,
}

impl<T> Recent<T> {
    fn new() -> Self {
        Self {
            items: VecDeque::new(),
            bytes: 0,
        }
    }

    fn push(&mut self, item: T, size: usize) -> usize {
        if size > QUEUE_BYTE_BUDGET {
            return 1;
        }
        let mut evicted = 0;
        while self.items.len() == QUEUE_CAPACITY || self.bytes > QUEUE_BYTE_BUDGET - size {
            self.pop();
            evicted += 1;
        }
        self.items.push_back((item, size));
        self.bytes += size;
        evicted
    }

    fn pop(&mut self) -> Option<T> {
        let (item, size) = self.items.pop_front()?;
        self.bytes -= size;
        Some(item)
    }

    fn clear(&mut self) -> usize {
        let count = self.items.len();
        self.items.clear();
        self.bytes = 0;
        count
    }
}

struct ByteReservation {
    used: Arc<AtomicUsize>,
    size: usize,
}

impl ByteReservation {
    fn reserve(used: &Arc<AtomicUsize>, size: usize) -> Option<Self> {
        used.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current
                .checked_add(size)
                .filter(|&next| next <= QUEUE_BYTE_BUDGET)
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

struct QueuedInput {
    timestamp_us: u64,
    input: Input,
    _reservation: Option<ByteReservation>,
}

struct Observation {
    sequence: u64,
    timestamp_us: u64,
    input: Input,
}

#[cfg(test)]
pub(crate) fn test_observer() -> (Observer, Receiver<Input>) {
    let (sender, observations) = mpsc::sync_channel::<QueuedInput>(QUEUE_CAPACITY);
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for queued in observations {
            if tx.send(queued.input).is_err() {
                break;
            }
        }
    });
    let observer = Observer {
        sender,
        metrics: Arc::new(IngressMetrics::new()),
    };
    (observer, rx)
}

#[derive(Clone)]
pub struct Observer {
    sender: SyncSender<QueuedInput>,
    metrics: Arc<IngressMetrics>,
}

struct IngressMetrics {
    queued_bytes: Arc<AtomicUsize>,
    unreported_drops: AtomicUsize,
    #[cfg(debug_assertions)]
    total_drops: AtomicUsize,
}

impl IngressMetrics {
    fn new() -> Self {
        Self {
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            unreported_drops: AtomicUsize::new(0),
            #[cfg(debug_assertions)]
            total_drops: AtomicUsize::new(0),
        }
    }

    fn record_drop(&self) {
        self.unreported_drops.fetch_add(1, Ordering::Relaxed);
        #[cfg(debug_assertions)]
        self.total_drops.fetch_add(1, Ordering::Relaxed);
    }
}

fn observation_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

impl Observer {
    pub(crate) fn send(&self, input: Input) {
        let timestamp_us = observation_time();
        let size = match &input {
            Input::Message(_, bytes) => bytes.capacity(),
            _ => 0,
        };
        let reservation = if size > 0 {
            match ByteReservation::reserve(&self.metrics.queued_bytes, size) {
                Some(reservation) => Some(reservation),
                None => {
                    self.metrics.record_drop();
                    return;
                }
            }
        } else {
            None
        };
        if self
            .sender
            .try_send(QueuedInput {
                timestamp_us,
                input,
                _reservation: reservation,
            })
            .is_err()
        {
            self.metrics.record_drop();
        }
    }
}

pub(crate) struct EndpointQueue {
    state: Mutex<(Recent<Vec<u8>>, bool)>,
    available: Condvar,
    #[cfg(debug_assertions)]
    dropped: AtomicUsize,
}

impl EndpointQueue {
    fn new() -> Self {
        Self {
            state: Mutex::new((Recent::new(), false)),
            available: Condvar::new(),
            #[cfg(debug_assertions)]
            dropped: AtomicUsize::new(0),
        }
    }

    fn push(&self, line: Vec<u8>) {
        let size = line.capacity();
        let _evicted = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0
            .push(line, size);
        #[cfg(debug_assertions)]
        self.dropped.fetch_add(_evicted, Ordering::Relaxed);
        self.available.notify_one();
    }

    pub(crate) fn receive(&self) -> Option<Vec<u8>> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self
            .available
            .wait_while(state, |(pending, closed)| {
                pending.items.is_empty() && !*closed
            })
            .unwrap_or_else(PoisonError::into_inner);
        state.0.pop()
    }

    pub(crate) fn discard(&self) {
        let _count = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0
            .clear();
        #[cfg(debug_assertions)]
        self.dropped.fetch_add(_count, Ordering::Relaxed);
    }

    pub(crate) fn discard_in_flight(&self) {
        #[cfg(debug_assertions)]
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state.lock().unwrap_or_else(PoisonError::into_inner).1
    }

    fn close(&self) {
        self.state.lock().unwrap_or_else(PoisonError::into_inner).1 = true;
        self.available.notify_one();
    }
}

pub struct Capture {
    observer: Observer,
    ending: Arc<Mutex<Option<(Input, u64)>>>,
    delivered: Receiver<()>,
    shutdown: Arc<OnceLock<Instant>>,
    endpoint_thread: thread::Thread,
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
        let (finished, delivered) = mpsc::channel();
        let (sender, observations) = mpsc::sync_channel::<QueuedInput>(QUEUE_CAPACITY);
        let metrics = Arc::new(IngressMetrics::new());
        let observer = Observer {
            sender,
            metrics: Arc::clone(&metrics),
        };
        observer.send(Input::Started);
        let ending = Arc::new(Mutex::new(None));
        let capture_ending = Arc::clone(&ending);
        let mut encoder = Encoder::new(
            Uuid::new_v4().to_string(),
            server,
            server_id,
            agent,
            include_payloads,
        );
        let records = Arc::new(EndpointQueue::new());
        let endpoint_records = Arc::clone(&records);

        let shutdown = Arc::new(OnceLock::new());
        let endpoint_shutdown = Arc::clone(&shutdown);
        let endpoint_thread = thread::Builder::new()
            .name("scoop-endpoint".into())
            .spawn(move || {
                endpoint::deliver(endpoint, &endpoint_records, diagnostics, &endpoint_shutdown);
                let _ = finished.send(());
            })
            .expect("spawn capture endpoint")
            .thread()
            .clone();
        thread::Builder::new()
            .name("scoop-capture".into())
            .spawn(move || {
                let mut sequence = 0_u64;
                #[cfg(debug_assertions)]
                let mut next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;

                for queued in observations {
                    let skipped = metrics.unreported_drops.swap(0, Ordering::Relaxed);
                    sequence += 1 + skipped as u64;
                    let observation = Observation {
                        sequence,
                        timestamp_us: queued.timestamp_us,
                        input: queued.input,
                    };
                    let encoded = encoder.encode(observation);
                    if let Some(control) = encoded.set_agent {
                        records.push(control);
                    }
                    if let Some(line) = encoded.record {
                        records.push(line);
                    } else {
                        records.discard_in_flight();
                    }
                    #[cfg(debug_assertions)]
                    if diagnostics && Instant::now() >= next_diagnostic {
                        report_diagnostics(&metrics, &records);
                        next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;
                    }
                }
                if let Some((input, timestamp_us)) = capture_ending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                {
                    let skipped = metrics.unreported_drops.swap(0, Ordering::Relaxed);
                    sequence += 1 + skipped as u64;
                    let observation = Observation {
                        sequence,
                        timestamp_us,
                        input,
                    };
                    let encoded = encoder.encode(observation);
                    if let Some(control) = encoded.set_agent {
                        records.push(control);
                    }
                    if let Some(line) = encoded.record {
                        records.push(line);
                    } else {
                        records.discard_in_flight();
                    }
                }
                records.close();
                #[cfg(debug_assertions)]
                if diagnostics {
                    report_diagnostics(&metrics, &records);
                }
            })
            .expect("spawn capture worker");

        Self {
            observer,
            ending,
            delivered,
            shutdown,
            endpoint_thread,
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
        let deadline = Instant::now() + SHUTDOWN_BUDGET;
        let _ = self.shutdown.set(deadline);
        self.endpoint_thread.unpark();
        *self.ending.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((Input::Ended(reason, exit_code, signal), observation_time()));
        drop(self.observer);
        let _ = self
            .delivered
            .recv_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

#[cfg(debug_assertions)]
fn report_diagnostics(metrics: &IngressMetrics, records: &EndpointQueue) {
    let observation_drops = metrics.total_drops.load(Ordering::Relaxed);
    let observation_bytes = metrics.queued_bytes.load(Ordering::Relaxed);
    let endpoint_bytes = records
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .0
        .bytes;
    let endpoint_drops = records.dropped.load(Ordering::Relaxed);
    eprintln!(
        "emanciscoop diagnostics: observation_bytes={observation_bytes} observation_drops={observation_drops} endpoint_bytes={endpoint_bytes} endpoint_drops={endpoint_drops}"
    );
}
