mod record;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError, TryLockError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use uuid::Uuid;

use crate::endpoint::{self, EmancipeConfig};
use record::Encoder;

pub const DEFAULT_FRAME_BYTES: usize = 256 * 1024;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
const QUEUE_BYTE_BUDGET: usize = 16 * 1024 * 1024;
const QUEUE_CAPACITY: usize = 32;
const OBSERVATION_LOCK_ATTEMPTS: usize = 32;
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

struct Observation {
    sequence: u64,
    timestamp_us: u64,
    input: Input,
}

#[cfg(test)]
pub(crate) fn test_observer() -> (Observer, Receiver<Input>) {
    let mut observer = Observer::new(false);
    let (tx, rx) = mpsc::channel();
    Arc::get_mut(&mut observer.0).unwrap().test_output = Some(tx);
    (observer, rx)
}

#[derive(Clone)]
pub struct Observer(Arc<Shared>);

struct Shared {
    state: Mutex<Producer>,
    available: Condvar,
    contention_drops: AtomicUsize,
    #[cfg(debug_assertions)]
    dropped: Option<AtomicUsize>,
    #[cfg(test)]
    test_output: Option<mpsc::Sender<Input>>,
}

struct Producer {
    pending: Recent<Observation>,
    sequence: u64,
    ending: Option<Observation>,
    closed: bool,
}

fn observation_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

impl Producer {
    fn observe(&mut self, input: Input, skipped: usize, timestamp_us: u64) -> Observation {
        self.sequence += 1 + skipped as u64;
        Observation {
            sequence: self.sequence,
            timestamp_us,
            input,
        }
    }
}

impl Shared {
    fn receive(&self) -> Option<Observation> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self
            .available
            .wait_while(state, |state| {
                state.pending.items.is_empty() && !state.closed
            })
            .unwrap_or_else(PoisonError::into_inner);
        state.pending.pop().or_else(|| state.ending.take())
    }
}

impl Observer {
    fn new(_diagnostics: bool) -> Self {
        Self(Arc::new(Shared {
            state: Mutex::new(Producer {
                pending: Recent::new(),
                sequence: 0,
                ending: None,
                closed: false,
            }),
            available: Condvar::new(),
            contention_drops: AtomicUsize::new(0),
            #[cfg(debug_assertions)]
            dropped: _diagnostics.then(|| AtomicUsize::new(0)),
            #[cfg(test)]
            test_output: None,
        }))
    }

    pub(crate) fn send(&self, input: Input) {
        #[cfg(test)]
        if let Some(output) = &self.0.test_output {
            let _ = output.send(input);
            return;
        }
        let timestamp_us = observation_time();
        // Only contend briefly with queue manipulation. Forwarding never parks
        // here, even if a peer is preempted while holding the mutex.
        let state = (0..OBSERVATION_LOCK_ATTEMPTS).find_map(|_| match self.0.state.try_lock() {
            Ok(state) => Some(state),
            Err(TryLockError::Poisoned(error)) => Some(error.into_inner()),
            Err(TryLockError::WouldBlock) => {
                std::hint::spin_loop();
                None
            }
        });
        let Some(mut state) = state else {
            self.0.contention_drops.fetch_add(1, Ordering::Relaxed);
            #[cfg(debug_assertions)]
            if let Some(dropped) = &self.0.dropped {
                dropped.fetch_add(1, Ordering::Relaxed);
            }
            return;
        };
        if state.closed {
            return;
        }
        let size = match &input {
            Input::Message(_, bytes) => bytes.capacity(),
            _ => 0,
        };
        // Allocate sequences under the same lock as publication. Contention drops
        // are reflected as gaps at the next publication, without replay or reordering.
        let observation = state.observe(
            input,
            self.0.contention_drops.swap(0, Ordering::Relaxed),
            timestamp_us,
        );
        let wake = state.pending.items.is_empty();
        let _evicted = state.pending.push(observation, size);
        #[cfg(debug_assertions)]
        if let Some(dropped) = &self.0.dropped {
            dropped.fetch_add(_evicted, Ordering::Relaxed);
        }
        drop(state);
        if wake {
            self.0.available.notify_one();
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
        let observer = Observer::new(diagnostics);
        observer.send(Input::Started);
        let encoder = Encoder::new(
            Uuid::new_v4().to_string(),
            server,
            server_id,
            agent,
            include_payloads,
        );
        let shared = Arc::clone(&observer.0);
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
                #[cfg(debug_assertions)]
                let mut next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;

                while let Some(observation) = shared.receive() {
                    if let Some(line) = encoder.encode(observation) {
                        records.push(line);
                    } else {
                        records.discard_in_flight();
                    }
                    #[cfg(debug_assertions)]
                    if diagnostics && Instant::now() >= next_diagnostic {
                        report_diagnostics(&shared, &records);
                        next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;
                    }
                }
                records.close();
                #[cfg(debug_assertions)]
                if diagnostics {
                    report_diagnostics(&shared, &records);
                }
            })
            .expect("spawn capture worker");

        Self {
            observer,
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
        {
            let mut state = self
                .observer
                .0
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let skipped = self.observer.0.contention_drops.swap(0, Ordering::Relaxed);
            state.ending = Some(state.observe(
                Input::Ended(reason, exit_code, signal),
                skipped,
                observation_time(),
            ));
            state.closed = true;
        }
        self.observer.0.available.notify_one();
        let _ = self
            .delivered
            .recv_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

#[cfg(debug_assertions)]
fn report_diagnostics(shared: &Shared, records: &EndpointQueue) {
    let observation_drops = shared
        .dropped
        .as_ref()
        .map_or(0, |count| count.load(Ordering::Relaxed));
    let observation_bytes = shared
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .pending
        .bytes;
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
