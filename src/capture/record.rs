use std::io::{self, Write};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

use super::{Direction, EndReason, Input, append_bounded};

const MAX_RECORD_BYTES: usize = super::MAX_FRAME_BYTES + 16 * 1024;
const REDACTED: &str = "[REDACTED]";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AgentSource {
    Explicit,
    Protocol,
    Ancestor,
}

pub(super) struct Encoder {
    capture_id: String,
    server: String,
    server_id: Option<String>,
    agent: Option<(String, AgentSource)>,
    include_payloads: bool,
}

pub(super) struct Encoded {
    pub(super) agent_detected: Option<Vec<u8>>,
    pub(super) record: Option<Vec<u8>>,
}

impl Encoder {
    pub(super) fn new(
        capture_id: String,
        server: String,
        server_id: Option<String>,
        agent: Option<(String, AgentSource)>,
        include_payloads: bool,
    ) -> Self {
        Self {
            capture_id,
            server,
            server_id,
            agent,
            include_payloads,
        }
    }

    pub(super) fn encode(
        &mut self,
        sequence: &mut u64,
        timestamp_us: u64,
        input: Input,
    ) -> Encoded {
        match input {
            Input::Started => self.single(*sequence, timestamp_us, Event::CaptureStarted),
            Input::Ended(reason, exit_code, signal) => self.single(
                *sequence,
                timestamp_us,
                Event::CaptureEnded {
                    reason,
                    exit_code,
                    signal,
                },
            ),
            Input::Oversized(direction) => self.single(
                *sequence,
                timestamp_us,
                Event::unparsed(direction, FrameError::FrameTooLarge),
            ),
            Input::Incomplete(direction) => self.single(
                *sequence,
                timestamp_us,
                Event::unparsed(direction, FrameError::InvalidMessage),
            ),
            Input::Message(direction, bytes) => {
                self.encode_message(sequence, timestamp_us, direction, &bytes)
            }
        }
    }

    fn single(&self, sequence: u64, timestamp_us: u64, event: Event<'_>) -> Encoded {
        Encoded {
            agent_detected: None,
            record: self.record(sequence, timestamp_us, event).line(),
        }
    }

    fn encode_message(
        &mut self,
        sequence: &mut u64,
        timestamp_us: u64,
        direction: Direction,
        bytes: &[u8],
    ) -> Encoded {
        if self.include_payloads {
            self.encode_with_payload(sequence, timestamp_us, direction, bytes)
        } else {
            self.encode_metadata_only(sequence, timestamp_us, direction, bytes)
        }
    }

    fn encode_metadata_only(
        &mut self,
        sequence: &mut u64,
        timestamp_us: u64,
        direction: Direction,
        bytes: &[u8],
    ) -> Encoded {
        let Some(parsed) = ParsedMetadata::parse(direction, bytes) else {
            return self.single(
                *sequence,
                timestamp_us,
                Event::unparsed(direction, FrameError::InvalidMessage),
            );
        };
        let agent_detected = self.maybe_update_agent(sequence, timestamp_us, parsed.detected_agent);
        let message = Message {
            direction,
            message_type: parsed.message_type,
            rpc_id: parsed.rpc_id.as_ref(),
            method: parsed.method.as_deref(),
            tool_name: parsed.tool_name.as_deref(),
            result_is_error: parsed.result_is_error,
            payload_bytes: bytes.len(),
            payload_status: PayloadStatus::Omitted,
            payload: None,
        };
        self.serialize_message_with_fallback(
            *sequence,
            timestamp_us,
            direction,
            message,
            agent_detected,
        )
    }

    fn encode_with_payload(
        &mut self,
        sequence: &mut u64,
        timestamp_us: u64,
        direction: Direction,
        bytes: &[u8],
    ) -> Encoded {
        let Ok(mut body) = serde_json::from_slice::<Value>(bytes) else {
            return self.single(
                *sequence,
                timestamp_us,
                Event::unparsed(direction, FrameError::InvalidMessage),
            );
        };
        let Some(message_type) = MessageType::classify(&body) else {
            return self.single(
                *sequence,
                timestamp_us,
                Event::unparsed(direction, FrameError::InvalidMessage),
            );
        };
        let detected = if matches!(direction, Direction::ClientToServer)
            && body.get("method").and_then(Value::as_str) == Some("initialize")
        {
            body.pointer("/params/clientInfo/name")
                .and_then(Value::as_str)
                .and_then(crate::agent::normalize_client_name)
        } else {
            None
        };
        let agent_detected = self.maybe_update_agent(sequence, timestamp_us, detected);
        redact(&mut body);
        let mut message = Message::from_value(direction, message_type, &body, bytes.len());
        message.payload = Some(&body);
        message.payload_status = PayloadStatus::Included;
        self.serialize_message_with_fallback(
            *sequence,
            timestamp_us,
            direction,
            message,
            agent_detected,
        )
    }

    fn maybe_update_agent(
        &mut self,
        sequence: &mut u64,
        timestamp_us: u64,
        detected: Option<String>,
    ) -> Option<Vec<u8>> {
        let detected = detected?;
        if let Some((_, AgentSource::Explicit)) = self.agent {
            return None;
        }
        let changed = self
            .agent
            .as_ref()
            .is_none_or(|(current, _)| current != &detected);
        self.agent = Some((detected.clone(), AgentSource::Protocol));
        if !changed {
            return None;
        }
        let line = self
            .record(
                *sequence,
                timestamp_us,
                Event::AgentDetected { agent: &detected },
            )
            .line();
        if line.is_some() {
            *sequence += 1;
        }
        line
    }

    fn serialize_message_with_fallback(
        &self,
        sequence: u64,
        timestamp_us: u64,
        direction: Direction,
        message: Message<'_>,
        agent_detected: Option<Vec<u8>>,
    ) -> Encoded {
        let mut record = self.record(sequence, timestamp_us, Event::Message(message));
        if let Some(line) = record.line() {
            return Encoded {
                agent_detected,
                record: Some(line),
            };
        }
        if let Event::Message(message) = &mut record.event
            && message.payload.take().is_some()
        {
            message.payload_status = PayloadStatus::TooLarge;
            if let Some(line) = record.line() {
                return Encoded {
                    agent_detected,
                    record: Some(line),
                };
            }
        }
        record.event = Event::unparsed(direction, FrameError::FrameTooLarge);
        Encoded {
            agent_detected,
            record: record.line(),
        }
    }

    fn record<'a>(&'a self, sequence: u64, timestamp_us: u64, event: Event<'a>) -> Record<'a> {
        Record {
            version: 1,
            capture_id: &self.capture_id,
            sequence,
            timestamp_us,
            transport: "stdio",
            server: &self.server,
            server_id: self.server_id.as_deref(),
            agent: self.agent.as_ref().map(|(label, _)| label.as_str()),
            event,
        }
    }
}

#[derive(Deserialize)]
struct RawRpc<'a> {
    #[serde(borrow)]
    jsonrpc: Option<&'a RawValue>,
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(borrow)]
    method: Option<&'a RawValue>,
    #[serde(borrow)]
    params: Option<&'a RawValue>,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct ToolCallParams {
    name: Option<String>,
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

#[derive(Deserialize)]
struct ResultMeta {
    #[serde(rename = "isError")]
    is_error: Option<bool>,
}

#[derive(Deserialize)]
struct ErrorMeta {
    code: Option<Value>,
    message: Option<String>,
}

struct ParsedMetadata {
    message_type: MessageType,
    rpc_id: Option<Value>,
    method: Option<String>,
    tool_name: Option<String>,
    result_is_error: Option<bool>,
    detected_agent: Option<String>,
}

impl ParsedMetadata {
    fn parse(direction: Direction, bytes: &[u8]) -> Option<Self> {
        let raw: RawRpc<'_> = serde_json::from_slice(bytes).ok()?;
        let version: String = serde_json::from_str(raw.jsonrpc?.get()).ok()?;
        if version != "2.0" {
            return None;
        }

        let rpc_id = match raw.id {
            Some(id_raw) => {
                let id: Value = serde_json::from_str(id_raw.get()).ok()?;
                if !(id.is_string() || id.is_i64() || id.is_u64() || id.is_null()) {
                    return None;
                }
                Some(id)
            }
            None => None,
        };

        let method = match raw.method {
            Some(method_raw) => Some(serde_json::from_str::<String>(method_raw.get()).ok()?),
            None => None,
        };

        if method.is_some()
            && raw.params.is_some_and(|params| {
                !matches!(
                    params.get().as_bytes().first().copied(),
                    Some(b'{' | b'[' | b'n')
                )
            })
        {
            return None;
        }

        let message_type = match (&method, &rpc_id, raw.result, raw.error) {
            (Some(_), Some(_), None, None) => MessageType::Request,
            (Some(_), None, None, None) => MessageType::Notification,
            (None, Some(_), Some(_), None) => MessageType::Response,
            (None, Some(_), None, Some(error_raw)) => {
                let err: ErrorMeta = serde_json::from_str(error_raw.get()).ok()?;
                let valid_code = err
                    .code
                    .as_ref()
                    .is_some_and(|code| code.is_i64() || code.is_u64());
                if valid_code && err.message.is_some() {
                    MessageType::ErrorResponse
                } else {
                    return None;
                }
            }
            _ => return None,
        };

        let tool_name = if method.as_deref() == Some("tools/call") && rpc_id.is_some() {
            raw.params
                .and_then(|p| serde_json::from_str::<ToolCallParams>(p.get()).ok())
                .and_then(|p| p.name)
        } else {
            None
        };

        let detected_agent = if matches!(direction, Direction::ClientToServer)
            && method.as_deref() == Some("initialize")
        {
            raw.params
                .and_then(|p| serde_json::from_str::<InitializeParams>(p.get()).ok())
                .and_then(|p| p.client_info)
                .and_then(|c| c.name)
                .and_then(|name| crate::agent::normalize_client_name(&name))
        } else {
            None
        };

        let result_is_error = raw
            .result
            .and_then(|r| serde_json::from_str::<ResultMeta>(r.get()).ok())
            .and_then(|r| r.is_error);

        Some(Self {
            message_type,
            rpc_id,
            method,
            tool_name,
            result_is_error,
            detected_agent,
        })
    }
}

#[derive(Serialize)]
struct Record<'a> {
    version: u8,
    capture_id: &'a str,
    sequence: u64,
    timestamp_us: u64,
    transport: &'static str,
    server: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent: Option<&'a str>,
    event: Event<'a>,
}

impl Record<'_> {
    fn line(&self) -> Option<Vec<u8>> {
        let mut line = LimitedLine(Vec::with_capacity(256));
        serde_json::to_writer(&mut line, self).ok()?;
        let LimitedLine(mut bytes) = line;
        append_bounded(&mut bytes, b"\n", MAX_RECORD_BYTES + 1);
        Some(bytes)
    }
}

struct LimitedLine(Vec<u8>);

impl Write for LimitedLine {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RECORD_BYTES - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        append_bounded(&mut self.0, bytes, MAX_RECORD_BYTES + 1);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Event<'a> {
    CaptureStarted,
    AgentDetected {
        agent: &'a str,
    },
    CaptureEnded {
        reason: EndReason,
        #[serde(skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        signal: Option<i32>,
    },
    Message(Message<'a>),
    UnparsedFrame {
        direction: Direction,
        reason: FrameError,
    },
}

impl Event<'_> {
    fn unparsed(direction: Direction, reason: FrameError) -> Self {
        Self::UnparsedFrame { direction, reason }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum FrameError {
    InvalidMessage,
    FrameTooLarge,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum PayloadStatus {
    Omitted,
    Included,
    TooLarge,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum MessageType {
    Request,
    Notification,
    Response,
    ErrorResponse,
}

#[derive(Serialize)]
struct Message<'a> {
    direction: Direction,
    message_type: MessageType,
    #[serde(skip_serializing_if = "Option::is_none")]
    rpc_id: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    method: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    result_is_error: Option<bool>,
    payload_bytes: usize,
    payload_status: PayloadStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<&'a Value>,
}

impl MessageType {
    fn classify(body: &Value) -> Option<Self> {
        let object = body.as_object()?;
        if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return None;
        }

        let rpc_id = object.get("id");
        if rpc_id.is_some_and(|id| !(id.is_string() || id.is_i64() || id.is_u64() || id.is_null()))
        {
            return None;
        }

        let method = object.get("method");
        let result = object.get("result");
        let error = object.get("error");
        if method.is_some()
            && object.get("params").is_some_and(|params| {
                !params.is_object() && !params.is_array() && !params.is_null()
            })
        {
            return None;
        }
        Some(match (method, rpc_id, result, error) {
            (Some(Value::String(_)), Some(_), None, None) => Self::Request,
            (Some(Value::String(_)), None, None, None) => Self::Notification,
            (None, Some(_), Some(_), None) => Self::Response,
            (None, Some(_), None, Some(Value::Object(error)))
                if error
                    .get("code")
                    .is_some_and(|code| code.is_i64() || code.is_u64())
                    && error.get("message").is_some_and(Value::is_string) =>
            {
                Self::ErrorResponse
            }
            _ => return None,
        })
    }
}

impl<'a> Message<'a> {
    fn from_value(
        direction: Direction,
        message_type: MessageType,
        body: &'a Value,
        payload_bytes: usize,
    ) -> Self {
        let rpc_id = body.get("id");
        let method = body.get("method").and_then(Value::as_str);
        let result = body.get("result");
        let tool_name = if method == Some("tools/call") && rpc_id.is_some() {
            body.pointer("/params/name").and_then(Value::as_str)
        } else {
            None
        };
        let result_is_error = result
            .and_then(|result| result.get("isError"))
            .and_then(Value::as_bool);

        Self {
            direction,
            message_type,
            rpc_id,
            method,
            tool_name,
            result_is_error,
            payload_bytes,
            payload_status: PayloadStatus::Omitted,
            payload: None,
        }
    }
}

fn redact(value: &mut Value) {
    match value {
        Value::Object(object) => {
            let redact_named_value = object
                .get("name")
                .or_else(|| object.get("key"))
                .and_then(Value::as_str)
                .is_some_and(secret_field);
            for (key, value) in object.iter_mut() {
                if secret_field(key) || (redact_named_value && key == "value") {
                    *value = Value::String(REDACTED.to_owned());
                } else {
                    redact(value);
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                redact(value);
            }
        }
        _ => {}
    }
}

fn secret_field(key: &str) -> bool {
    let mut normalized = [0_u8; 24];
    let mut bytes = key.bytes().rev().filter(u8::is_ascii_alphanumeric);
    let mut len = 0;
    for slot in &mut normalized {
        let Some(byte) = bytes.next() else { break };
        *slot = byte.to_ascii_lowercase();
        len += 1;
    }
    let complete = bytes.next().is_none();
    let normalized = &mut normalized[..len];
    normalized.reverse();

    // Generic token fields are matched exactly so pagination tokens remain visible.
    if complete
        && matches!(
            &*normalized,
            b"authorization"
                | b"proxyauthorization"
                | b"cookie"
                | b"cookies"
                | b"setcookie"
                | b"token"
                | b"idtoken"
                | b"githubtoken"
                | b"pwd"
                | b"credentials"
                | b"sessionid"
        )
    {
        return true;
    }
    const SECRET_SUFFIXES: &[&[u8]] = &[
        b"apikey",
        b"password",
        b"passwd",
        b"secret",
        b"secretkey",
        b"secretaccesskey",
        b"privatekey",
        b"passphrase",
        b"credentials",
        b"sessionid",
        b"apitoken",
        b"authtoken",
        b"accesstoken",
        b"refreshtoken",
        b"bearertoken",
        b"sessiontoken",
    ];
    SECRET_SUFFIXES
        .iter()
        .any(|suffix| normalized.ends_with(suffix))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_message(include_payloads: bool, json: &[u8]) -> Value {
        let mut encoder = Encoder::new(
            "cap-1".to_owned(),
            "fixture".to_owned(),
            Some("srv-1".to_owned()),
            None,
            include_payloads,
        );
        let mut seq = 1;
        let line = encoder
            .encode(
                &mut seq,
                42,
                Input::Message(Direction::ClientToServer, json.to_vec()),
            )
            .record
            .expect("encoded record");
        assert!(line.ends_with(b"\n"));
        assert!(line.len() - 1 <= MAX_RECORD_BYTES);
        serde_json::from_slice(&line).expect("valid json line")
    }

    #[test]
    fn parses_mcp_messages_and_null_params() {
        let call = encode_message(
            false,
            br#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"echo","arguments":{}}}"#,
        );
        assert_eq!(call["event"]["type"], "message");
        assert_eq!(call["event"]["message_type"], "request");
        assert_eq!(call["event"]["rpc_id"], 7);
        assert_eq!(call["event"]["tool_name"], "echo");
        assert_eq!(call["event"]["payload_status"], "omitted");
        assert!(call["event"].get("payload").is_none());

        let null_params = encode_message(
            false,
            br#"{"jsonrpc":"2.0","id":"r1","method":"tools/list","params":null}"#,
        );
        assert_eq!(null_params["event"]["type"], "message");
        assert_eq!(null_params["event"]["method"], "tools/list");

        let bad_params = encode_message(
            false,
            br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":42}"#,
        );
        assert_eq!(bad_params["event"]["type"], "unparsed_frame");
        assert_eq!(bad_params["event"]["reason"], "invalid_message");

        let tool_err = encode_message(
            false,
            br#"{"jsonrpc":"2.0","id":7,"result":{"isError":true,"content":[]}}"#,
        );
        assert_eq!(tool_err["event"]["message_type"], "response");
        assert_eq!(tool_err["event"]["result_is_error"], true);

        let rpc_err = encode_message(
            false,
            br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}"#,
        );
        assert_eq!(rpc_err["event"]["message_type"], "error_response");
        assert!(rpc_err["event"]["rpc_id"].is_null());
    }

    #[test]
    fn redacts_exact_secret_keys_nested() {
        let record = encode_message(
            true,
            br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fetch","arguments":{"X-Api-Key":"k1","nested":[{"Secret_Access_Key":"k2"}],"headers":[{"name":"Authorization","value":"Bearer xyz"}],"page_token":"keep"}}}"#,
        );
        assert_eq!(record["event"]["payload_status"], "included");
        let args = &record["event"]["payload"]["params"]["arguments"];
        assert_eq!(args["X-Api-Key"], REDACTED);
        assert_eq!(args["nested"][0]["Secret_Access_Key"], REDACTED);
        assert_eq!(args["headers"][0]["value"], REDACTED);
        assert_eq!(args["page_token"], "keep");
    }

    #[test]
    fn falls_back_when_payload_or_metadata_exceeds_record_limit() {
        // Payload fits in MAX_FRAME_BYTES, but adding envelope pushes record over MAX_RECORD_BYTES.
        let big_arg = "a".repeat(MAX_RECORD_BYTES - 128);
        let payload_msg = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"echo","arguments":{{"text":"{big_arg}"}}}}}}"#
        );
        let fallback = encode_message(true, payload_msg.as_bytes());
        assert_eq!(fallback["event"]["type"], "message");
        assert_eq!(fallback["event"]["payload_status"], "too_large");
        assert!(fallback["event"].get("payload").is_none());

        // Metadata itself (long method name) exceeds MAX_RECORD_BYTES -> frame_too_large.
        let huge_method = "m".repeat(MAX_RECORD_BYTES - 64);
        let huge_meta_msg = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{huge_method}"}}"#);
        let unparsed = encode_message(false, huge_meta_msg.as_bytes());
        assert_eq!(unparsed["event"]["type"], "unparsed_frame");
        assert_eq!(unparsed["event"]["reason"], "frame_too_large");
    }
}
