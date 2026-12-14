#[cfg(test)]
mod redact;
pub(crate) mod wire;

use std::collections::VecDeque;
#[cfg(debug_assertions)]
use std::io::{self, Write};
#[cfg(debug_assertions)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use uuid::Uuid;

use crate::agent;
use crate::endpoint::{self, EmancipeConfig};
use wire::{StartupProbeResult, WireFrame};

pub const DEFAULT_FRAME_BYTES: usize = 256 * 1024;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
const QUEUE_BYTE_BUDGET: usize = 16 * 1024 * 1024;
const QUEUE_CAPACITY: usize = 32;
const STARTUP_MAX_FRAMES: usize = 8;
const STARTUP_MAX_BYTES: usize = 8 * 1024 * 1024;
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

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    ClientToServer,
    ServerToClient,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Terminator {
    Lf,
    Crlf,
    None,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OmitReason {
    FrameTooLarge,
    Incomplete,
}

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EndReason {
    ChildExited,
    SpawnFailed,
    IoError,
    Interrupted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentSource {
    Explicit,
    Initialize,
    Ancestor,
    Unknown,
}

impl AgentSource {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Explicit => "explicit",
            Self::Initialize => "initialize",
            Self::Ancestor => "ancestor",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AgentIdentity {
    pub(crate) label: Option<String>,
    pub(crate) source: AgentSource,
    pub(crate) revision: i64,
}

impl AgentIdentity {
    fn initial(explicit: Option<String>) -> Self {
        if let Some(label) = explicit {
            return Self {
                label: Some(label),
                source: AgentSource::Explicit,
                revision: 1,
            };
        }
        if let Some(label) = agent::detect_from_ancestors() {
            return Self {
                label: Some(label),
                source: AgentSource::Ancestor,
                revision: 1,
            };
        }
        Self {
            label: None,
            source: AgentSource::Unknown,
            revision: 0,
        }
    }

    fn apply_initialize(&mut self, detected: String) -> bool {
        if self.source == AgentSource::Explicit {
            return false;
        }
        let changed = self.label.as_deref() != Some(detected.as_str())
            || self.source != AgentSource::Initialize;
        if !changed {
            return false;
        }
        self.label = Some(detected);
        self.source = AgentSource::Initialize;
        self.revision += 1;
        true
    }
}

#[derive(Clone)]
pub(crate) struct SessionMeta {
    pub(crate) capture_id: String,
    pub(crate) server: String,
    pub(crate) server_id: Option<String>,
}

pub(crate) enum Input {
    Started,
    Frame {
        direction: Direction,
        bytes: Arc<[u8]>,
        terminator: Terminator,
    },
    Omitted {
        direction: Direction,
        observed_bytes: usize,
        terminator: Terminator,
        reason: OmitReason,
    },
}

struct TerminalEvent {
    timestamp_us: u64,
    reason: EndReason,
    exit_code: Option<i32>,
    signal: Option<i32>,
    stdout_drain_incomplete: bool,
}

struct QueuedInput {
    timestamp_us: u64,
    dropped_before: usize,
    input: Input,
    byte_size: usize,
}

struct StartupPrefix {
    active: bool,
    seen_frames: usize,
    seen_bytes: usize,
    queued: VecDeque<Arc<[u8]>>,
}

impl StartupPrefix {
    fn new(enabled: bool) -> Self {
        Self {
            active: enabled,
            seen_frames: 0,
            seen_bytes: 0,
            queued: VecDeque::new(),
        }
    }

    fn offer(&mut self, bytes: &Arc<[u8]>) -> bool {
        if !self.active {
            return false;
        }
        let len = bytes.len();
        if self.seen_frames >= STARTUP_MAX_FRAMES
            || self.seen_bytes.saturating_add(len) > STARTUP_MAX_BYTES
        {
            self.active = false;
            return false;
        }
        self.seen_frames += 1;
        self.seen_bytes += len;
        self.queued.push_back(Arc::clone(bytes));
        true
    }

    fn disable(&mut self) {
        self.active = false;
        self.queued.clear();
        self.queued.shrink_to_fit();
    }
}

struct IngressState {
    items: VecDeque<QueuedInput>,
    bytes: usize,
    unreported_drops: usize,
    #[cfg(debug_assertions)]
    total_drops: usize,
    startup: StartupPrefix,
    terminal: Option<TerminalEvent>,
    closed: bool,
}

struct IngressQueue {
    state: Mutex<IngressState>,
    available: Condvar,
}

enum IngressWork {
    Startup(Arc<[u8]>),
    Event(QueuedInput),
    Terminal(TerminalEvent, usize),
}

impl IngressQueue {
    fn new(startup_enabled: bool) -> Self {
        Self {
            state: Mutex::new(IngressState {
                items: VecDeque::new(),
                bytes: 0,
                unreported_drops: 0,
                #[cfg(debug_assertions)]
                total_drops: 0,
                startup: StartupPrefix::new(startup_enabled),
                terminal: None,
                closed: false,
            }),
            available: Condvar::new(),
        }
    }

    fn send(&self, input: Input) {
        let timestamp_us = observation_time();
        let byte_size = match &input {
            Input::Frame { bytes, .. } => bytes.len(),
            _ => 0,
        };
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return;
        }

        let mut woke = false;
        if let Input::Frame {
            direction: Direction::ClientToServer,
            bytes,
            ..
        } = &input
        {
            woke = state.startup.offer(bytes);
        }

        let has_capacity = state.items.len() < QUEUE_CAPACITY
            && state.bytes.saturating_add(byte_size) <= QUEUE_BYTE_BUDGET;
        if has_capacity {
            let dropped_before = std::mem::take(&mut state.unreported_drops);
            state.bytes += byte_size;
            state.items.push_back(QueuedInput {
                timestamp_us,
                dropped_before,
                input,
                byte_size,
            });
            woke = true;
        } else {
            state.unreported_drops += 1;
            #[cfg(debug_assertions)]
            {
                state.total_drops += 1;
            }
        }
        drop(state);
        if woke {
            self.available.notify_one();
        }
    }

    fn finish(
        &self,
        reason: EndReason,
        exit_code: Option<i32>,
        signal: Option<i32>,
        stdout_drain_incomplete: bool,
    ) {
        let timestamp_us = observation_time();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.terminal = Some(TerminalEvent {
            timestamp_us,
            reason,
            exit_code,
            signal,
            stdout_drain_incomplete,
        });
        state.closed = true;
        drop(state);
        self.available.notify_one();
    }

    fn disable_startup(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.startup.disable();
    }

    fn next(&self) -> Option<IngressWork> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self
            .available
            .wait_while(state, |s| {
                s.startup.queued.is_empty()
                    && s.items.is_empty()
                    && s.terminal.is_none()
                    && !s.closed
            })
            .unwrap_or_else(PoisonError::into_inner);

        if let Some(frame) = state.startup.queued.pop_front() {
            return Some(IngressWork::Startup(frame));
        }
        if let Some(queued) = state.items.pop_front() {
            state.bytes -= queued.byte_size;
            return Some(IngressWork::Event(queued));
        }
        if let Some(terminal) = state.terminal.take() {
            let dropped_before = std::mem::take(&mut state.unreported_drops);
            return Some(IngressWork::Terminal(terminal, dropped_before));
        }
        None
    }
}

#[cfg(test)]
pub(crate) fn test_observer() -> (Observer, Receiver<Input>) {
    let ingress = Arc::new(IngressQueue::new(false));
    let worker_ingress = Arc::clone(&ingress);
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        while let Some(work) = worker_ingress.next() {
            if let IngressWork::Event(queued) = work
                && tx.send(queued.input).is_err()
            {
                break;
            }
        }
    });
    (Observer { ingress }, rx)
}

#[derive(Clone)]
pub struct Observer {
    ingress: Arc<IngressQueue>,
}

impl Observer {
    pub(crate) fn send(&self, input: Input) {
        self.ingress.send(input);
    }
}

fn observation_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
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

struct EndpointState {
    meta: SessionMeta,
    identity: AgentIdentity,
    pending: Recent<WireFrame>,
    closed: bool,
}

pub(crate) enum EndpointWork {
    Identity(AgentIdentity),
    Frame(WireFrame),
    Closed,
}

pub(crate) struct EndpointQueue {
    state: Mutex<EndpointState>,
    available: Condvar,
    #[cfg(debug_assertions)]
    dropped: AtomicUsize,
}

impl EndpointQueue {
    fn new(meta: SessionMeta, identity: AgentIdentity) -> Self {
        Self {
            state: Mutex::new(EndpointState {
                meta,
                identity,
                pending: Recent::new(),
                closed: false,
            }),
            available: Condvar::new(),
            #[cfg(debug_assertions)]
            dropped: AtomicUsize::new(0),
        }
    }

    pub(crate) fn session_snapshot(&self) -> (SessionMeta, AgentIdentity) {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        (state.meta.clone(), state.identity.clone())
    }

    fn publish_identity(&self, identity: AgentIdentity) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if identity.revision > state.identity.revision {
            state.identity = identity;
            drop(state);
            self.available.notify_one();
        }
    }

    fn push(&self, frame: WireFrame) {
        let size = frame.byte_size();
        let _evicted = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .push(frame, size);
        #[cfg(debug_assertions)]
        self.dropped.fetch_add(_evicted, Ordering::Relaxed);
        self.available.notify_one();
    }

    /// Wait for a newer identity revision, a queued wire frame, or queue closure.
    /// Always prioritizes delivering an unsent identity revision before the next event.
    pub(crate) fn next_work(
        &self,
        sent_revision: Option<i64>,
        unsent: &mut Option<WireFrame>,
    ) -> EndpointWork {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self
            .available
            .wait_while(state, |s| {
                let has_newer_identity = sent_revision.is_some_and(|rev| s.identity.revision > rev);
                !has_newer_identity && unsent.is_none() && s.pending.items.is_empty() && !s.closed
            })
            .unwrap_or_else(PoisonError::into_inner);

        if sent_revision.is_some_and(|rev| state.identity.revision > rev) {
            return EndpointWork::Identity(state.identity.clone());
        }
        if let Some(frame) = unsent.take().or_else(|| state.pending.pop()) {
            return EndpointWork::Frame(frame);
        }
        EndpointWork::Closed
    }

    pub(crate) fn discard(&self) {
        let _count = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .clear();
        #[cfg(debug_assertions)]
        self.dropped.fetch_add(_count, Ordering::Relaxed);
    }

    pub(crate) fn discard_in_flight(&self) {
        #[cfg(debug_assertions)]
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed
    }

    fn close(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed = true;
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
        explicit_agent: Option<String>,
        max_frame_bytes: usize,
        endpoint: EmancipeConfig,
        diagnostics: bool,
    ) -> Self {
        let (finished, delivered) = mpsc::channel();
        let startup_enabled = explicit_agent.is_none();
        let ingress = Arc::new(IngressQueue::new(startup_enabled));
        let observer = Observer {
            ingress: Arc::clone(&ingress),
        };
        observer.send(Input::Started);

        let capture_id = Uuid::new_v4().to_string();
        let initial_identity = AgentIdentity::initial(explicit_agent);
        let meta = SessionMeta {
            capture_id: capture_id.clone(),
            server,
            server_id,
        };
        let records = Arc::new(EndpointQueue::new(meta, initial_identity.clone()));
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
                let mut identity = initial_identity;
                let mut sequence = 0_u64;
                #[cfg(debug_assertions)]
                let mut next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;

                while let Some(work) = ingress.next() {
                    match work {
                        IngressWork::Startup(bytes) => {
                            if let StartupProbeResult::Initialize(detected) =
                                wire::probe_initialize_agent(&bytes)
                            {
                                ingress.disable_startup();
                                if let Some(label) = detected
                                    && identity.apply_initialize(label)
                                {
                                    records.publish_identity(identity.clone());
                                }
                            }
                        }
                        IngressWork::Event(queued) => {
                            sequence += 1 + queued.dropped_before as u64;
                            let encoded = match queued.input {
                                Input::Started => {
                                    wire::encode_started(&capture_id, sequence, queued.timestamp_us)
                                }
                                Input::Frame {
                                    direction,
                                    bytes,
                                    terminator,
                                } => wire::encode_frame(
                                    &capture_id,
                                    sequence,
                                    queued.timestamp_us,
                                    direction,
                                    bytes,
                                    terminator,
                                ),
                                Input::Omitted {
                                    direction,
                                    observed_bytes,
                                    terminator,
                                    reason,
                                } => wire::encode_omitted(
                                    &capture_id,
                                    sequence,
                                    queued.timestamp_us,
                                    direction,
                                    observed_bytes,
                                    terminator,
                                    reason,
                                ),
                            };
                            if let Some(frame) = encoded {
                                records.push(frame);
                            } else {
                                records.discard_in_flight();
                            }
                        }
                        IngressWork::Terminal(terminal, dropped_before) => {
                            sequence += 1 + dropped_before as u64;
                            if let Some(frame) = wire::encode_ended(
                                &capture_id,
                                sequence,
                                terminal.timestamp_us,
                                terminal.reason,
                                terminal.exit_code,
                                terminal.signal,
                                terminal.stdout_drain_incomplete,
                            ) {
                                records.push(frame);
                            } else {
                                records.discard_in_flight();
                            }
                            break;
                        }
                    }
                    #[cfg(debug_assertions)]
                    if diagnostics && Instant::now() >= next_diagnostic {
                        report_diagnostics(&ingress, &records);
                        next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;
                    }
                }
                records.close();
                #[cfg(debug_assertions)]
                if diagnostics {
                    report_diagnostics(&ingress, &records);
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

    pub fn finish(
        self,
        reason: EndReason,
        exit_code: Option<i32>,
        signal: Option<i32>,
        stdout_drain_incomplete: bool,
    ) {
        let deadline = Instant::now() + SHUTDOWN_BUDGET;
        let _ = self.shutdown.set(deadline);
        self.endpoint_thread.unpark();
        self.observer
            .ingress
            .finish(reason, exit_code, signal, stdout_drain_incomplete);
        drop(self.observer);
        let _ = self
            .delivered
            .recv_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

#[cfg(debug_assertions)]
fn report_diagnostics(ingress: &IngressQueue, records: &EndpointQueue) {
    let (observation_bytes, observation_drops) = {
        let state = ingress.state.lock().unwrap_or_else(PoisonError::into_inner);
        (state.bytes, state.total_drops)
    };
    let endpoint_bytes = records
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .pending
        .bytes;
    let endpoint_drops = records.dropped.load(Ordering::Relaxed);
    let _ = writeln!(
        io::stderr(),
        "emanciscoop diagnostics: observation_bytes={observation_bytes} \
         observation_drops={observation_drops} endpoint_bytes={endpoint_bytes} \
         endpoint_drops={endpoint_drops}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(direction: Direction, bytes: &[u8]) -> Input {
        Input::Frame {
            direction,
            bytes: Arc::from(bytes),
            terminator: Terminator::Lf,
        }
    }

    #[test]
    fn startup_survives_ingress_loss_and_gaps_follow_enqueue_order() {
        let ingress = IngressQueue::new(true);
        for _ in 0..QUEUE_CAPACITY {
            ingress.send(frame(Direction::ServerToClient, b"old"));
        }
        let init = br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"clientInfo":{"name":"codex-cli"}}}"#;
        thread::scope(|scope| {
            scope.spawn(|| ingress.send(frame(Direction::ClientToServer, init)));
            scope.spawn(|| ingress.send(frame(Direction::ServerToClient, b"dropped")));
        });
        let Some(IngressWork::Startup(bytes)) = ingress.next() else {
            panic!("missing startup frame")
        };
        assert_eq!(&*bytes, init);
        ingress.disable_startup();
        for _ in 0..QUEUE_CAPACITY {
            let Some(IngressWork::Event(event)) = ingress.next() else {
                panic!("missing earlier frame")
            };
            assert_eq!(event.dropped_before, 0);
        }
        ingress.send(frame(Direction::ClientToServer, b"next"));
        ingress.finish(EndReason::ChildExited, Some(0), None, false);
        assert!(matches!(
            ingress.next(),
            Some(IngressWork::Event(QueuedInput {
                dropped_before: 2,
                ..
            }))
        ));
        assert!(matches!(ingress.next(), Some(IngressWork::Terminal(_, 0))));
        assert!(ingress.next().is_none());
    }

    #[test]
    fn full_ingress_preserves_terminal_and_tail_gap() {
        let ingress = IngressQueue::new(false);
        for _ in 0..QUEUE_CAPACITY + 3 {
            ingress.send(frame(Direction::ServerToClient, b"full"));
        }
        ingress.finish(EndReason::ChildExited, Some(0), None, true);
        for _ in 0..QUEUE_CAPACITY {
            assert!(matches!(ingress.next(), Some(IngressWork::Event(_))));
        }
        assert!(matches!(
            ingress.next(),
            Some(IngressWork::Terminal(
                TerminalEvent {
                    stdout_drain_incomplete: true,
                    ..
                },
                3
            ))
        ));
    }

    #[test]
    fn newer_identity_precedes_unsent_and_queued_frames_even_on_overflow() {
        let meta = SessionMeta {
            capture_id: "session".into(),
            server: "demo".into(),
            server_id: None,
        };
        let mut identity = AgentIdentity {
            label: None,
            source: AgentSource::Unknown,
            revision: 0,
        };
        let queue = EndpointQueue::new(meta, identity.clone());
        let (_, snapshot) = queue.session_snapshot();
        let mut unsent = wire::encode_started("session", 1, 1);
        for seq in 2..=QUEUE_CAPACITY as u64 + 3 {
            queue.push(wire::encode_started("session", seq, 1).unwrap());
        }
        assert!(identity.apply_initialize("Codex".into()));
        queue.publish_identity(identity.clone());
        queue.publish_identity(snapshot.clone());
        queue.publish_identity(identity.clone());
        let EndpointWork::Identity(update) = queue.next_work(Some(snapshot.revision), &mut unsent)
        else {
            panic!("missing update")
        };
        assert_eq!(update.label.as_deref(), Some("Codex"));
        for seq in [1, 4] {
            let EndpointWork::Frame(frame) = queue.next_work(Some(update.revision), &mut unsent)
            else {
                panic!("missing event")
            };
            let header: serde_json::Value = serde_json::from_slice(&frame.header).unwrap();
            assert_eq!(header["sequence"], seq);
        }
    }
}
