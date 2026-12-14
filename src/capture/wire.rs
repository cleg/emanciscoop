use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{AgentIdentity, Direction, EndReason, OmitReason, SessionMeta, Terminator};

pub(crate) const PROTOCOL_VERSION: u8 = 2;
pub(crate) const MAX_HEADER_BYTES: usize = 32 * 1024;

pub(crate) struct WireFrame {
    pub(crate) header: Vec<u8>,
    pub(crate) body: Option<Arc<[u8]>>,
}

impl WireFrame {
    pub(crate) fn byte_size(&self) -> usize {
        self.header.capacity() + self.body.as_ref().map_or(0, |body| body.len())
    }
}

#[derive(Serialize)]
struct SessionInfoHeader<'a> {
    version: u8,
    #[serde(rename = "type")]
    frame_type: &'static str,
    capture_id: &'a str,
    transport: &'static str,
    server: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_id: Option<&'a str>,
    agent: Option<&'a str>,
    agent_source: &'static str,
    agent_revision: i64,
    payload_bytes: usize,
}

#[derive(Serialize)]
struct AgentUpdateHeader<'a> {
    version: u8,
    #[serde(rename = "type")]
    frame_type: &'static str,
    capture_id: &'a str,
    agent: Option<&'a str>,
    agent_source: &'static str,
    agent_revision: i64,
    payload_bytes: usize,
}

#[derive(Serialize)]
struct EventHeader<'a> {
    version: u8,
    #[serde(rename = "type")]
    frame_type: &'static str,
    capture_id: &'a str,
    sequence: u64,
    timestamp_us: u64,
    #[serde(flatten)]
    kind: EventKind<'a>,
    payload_bytes: usize,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum EventKind<'a> {
    CaptureStarted,
    Frame {
        direction: Direction,
        terminator: Terminator,
        observed_bytes: usize,
    },
    Omitted {
        direction: Direction,
        observed_bytes: usize,
        terminator: Terminator,
        reason: OmitReason,
    },
    CaptureEnded {
        reason: EndReason,
        #[serde(skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        signal: Option<i32>,
        stdout_drain_incomplete: bool,
        #[serde(skip)]
        _marker: std::marker::PhantomData<&'a ()>,
    },
}

fn serialize_header<T: Serialize>(header: &T) -> Option<Vec<u8>> {
    let mut line = Vec::with_capacity(256);
    serde_json::to_writer(&mut line, header).ok()?;
    if line.len() > MAX_HEADER_BYTES {
        return None;
    }
    line.push(b'\n');
    Some(line)
}

pub(crate) fn encode_session_info(meta: &SessionMeta, identity: &AgentIdentity) -> Option<Vec<u8>> {
    serialize_header(&SessionInfoHeader {
        version: PROTOCOL_VERSION,
        frame_type: "session_info",
        capture_id: &meta.capture_id,
        transport: "stdio",
        server: &meta.server,
        server_id: meta.server_id.as_deref(),
        agent: identity.label.as_deref(),
        agent_source: identity.source.as_str(),
        agent_revision: identity.revision,
        payload_bytes: 0,
    })
}

pub(crate) fn encode_agent_update(capture_id: &str, identity: &AgentIdentity) -> Option<Vec<u8>> {
    serialize_header(&AgentUpdateHeader {
        version: PROTOCOL_VERSION,
        frame_type: "agent_update",
        capture_id,
        agent: identity.label.as_deref(),
        agent_source: identity.source.as_str(),
        agent_revision: identity.revision,
        payload_bytes: 0,
    })
}

pub(crate) fn encode_started(
    capture_id: &str,
    sequence: u64,
    timestamp_us: u64,
) -> Option<WireFrame> {
    let header = serialize_header(&EventHeader {
        version: PROTOCOL_VERSION,
        frame_type: "event",
        capture_id,
        sequence,
        timestamp_us,
        kind: EventKind::CaptureStarted,
        payload_bytes: 0,
    })?;
    Some(WireFrame { header, body: None })
}

pub(crate) fn encode_frame(
    capture_id: &str,
    sequence: u64,
    timestamp_us: u64,
    direction: Direction,
    bytes: Arc<[u8]>,
    terminator: Terminator,
) -> Option<WireFrame> {
    let payload_bytes = bytes.len();
    let header = serialize_header(&EventHeader {
        version: PROTOCOL_VERSION,
        frame_type: "event",
        capture_id,
        sequence,
        timestamp_us,
        kind: EventKind::Frame {
            direction,
            terminator,
            observed_bytes: payload_bytes,
        },
        payload_bytes,
    })?;
    let body = if payload_bytes == 0 {
        None
    } else {
        Some(bytes)
    };
    Some(WireFrame { header, body })
}

pub(crate) fn encode_omitted(
    capture_id: &str,
    sequence: u64,
    timestamp_us: u64,
    direction: Direction,
    observed_bytes: usize,
    terminator: Terminator,
    reason: OmitReason,
) -> Option<WireFrame> {
    let header = serialize_header(&EventHeader {
        version: PROTOCOL_VERSION,
        frame_type: "event",
        capture_id,
        sequence,
        timestamp_us,
        kind: EventKind::Omitted {
            direction,
            observed_bytes,
            terminator,
            reason,
        },
        payload_bytes: 0,
    })?;
    Some(WireFrame { header, body: None })
}

pub(crate) fn encode_ended(
    capture_id: &str,
    sequence: u64,
    timestamp_us: u64,
    reason: EndReason,
    exit_code: Option<i32>,
    signal: Option<i32>,
    stdout_drain_incomplete: bool,
) -> Option<WireFrame> {
    let header = serialize_header(&EventHeader {
        version: PROTOCOL_VERSION,
        frame_type: "event",
        capture_id,
        sequence,
        timestamp_us,
        kind: EventKind::CaptureEnded {
            reason,
            exit_code,
            signal,
            stdout_drain_incomplete,
            _marker: std::marker::PhantomData,
        },
        payload_bytes: 0,
    })?;
    Some(WireFrame { header, body: None })
}

/// Bounded startup-only extractor for `initialize.params.clientInfo.name`.
/// Never rewrites or allocates a full JSON Value tree.
#[derive(Deserialize)]
struct InitializeProbe {
    jsonrpc: Option<String>,
    id: Option<serde::de::IgnoredAny>,
    method: Option<String>,
    params: Option<InitializeParams>,
}

#[derive(Deserialize)]
struct InitializeParams {
    #[serde(rename = "clientInfo")]
    client_info: Option<ClientInfo>,
}

#[derive(Deserialize)]
struct ClientInfo {
    name: Option<String>,
}

pub(crate) enum StartupProbeResult {
    /// A valid `initialize` request was seen (with optional normalized agent name).
    Initialize(Option<String>),
    /// Not an `initialize` request (e.g., leading notification or malformed frame).
    Other,
}

pub(crate) fn probe_initialize_agent(bytes: &[u8]) -> StartupProbeResult {
    let Ok(probe) = serde_json::from_slice::<InitializeProbe>(bytes) else {
        return StartupProbeResult::Other;
    };
    if probe.jsonrpc.as_deref() != Some("2.0")
        || probe.id.is_none()
        || probe.method.as_deref() != Some("initialize")
    {
        return StartupProbeResult::Other;
    }
    let name = probe
        .params
        .and_then(|p| p.client_info)
        .and_then(|c| c.name)
        .and_then(|n| crate::agent::normalize_client_name(&n));
    StartupProbeResult::Initialize(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probes_initialize_client_name_without_value_tree() {
        let req = br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","clientInfo":{"name":"codex-cli","version":"1.0"}}}"#;
        match probe_initialize_agent(req) {
            StartupProbeResult::Initialize(name) => assert_eq!(name.as_deref(), Some("Codex")),
            StartupProbeResult::Other => panic!("expected initialize"),
        }

        let notif = br#"{"jsonrpc":"2.0","method":"notifications/progress","params":{}}"#;
        assert!(matches!(
            probe_initialize_agent(notif),
            StartupProbeResult::Other
        ));

        let bad = b"not json";
        assert!(matches!(
            probe_initialize_agent(bad),
            StartupProbeResult::Other
        ));
    }
}
