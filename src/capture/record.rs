use std::io::{self, Write};

use serde::Serialize;
use serde_json::Value;

use super::{Direction, EndReason, Input, Observation, append_bounded};

const MAX_RECORD_BYTES: usize = super::MAX_FRAME_BYTES + 16 * 1024;
const REDACTED: &str = "[REDACTED]";

pub(super) struct Encoder {
    capture_id: String,
    server: String,
    server_id: Option<String>,
    agent: Option<String>,
    include_payloads: bool,
}

pub(super) struct Encoded {
    pub(super) set_agent: Option<Vec<u8>>,
    pub(super) record: Option<Vec<u8>>,
}

impl Encoder {
    pub(super) fn new(
        capture_id: String,
        server: String,
        server_id: Option<String>,
        agent: Option<String>,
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

    pub(super) fn encode(&mut self, observation: Observation) -> Encoded {
        let mut set_agent = None;
        match observation.input {
            Input::Started => Encoded {
                set_agent: None,
                record: self.record(observation.sequence, observation.timestamp_us, Event::CaptureStarted).line(),
            },
            Input::Ended(reason, exit_code, signal) => Encoded {
                set_agent: None,
                record: self
                    .record(
                        observation.sequence,
                        observation.timestamp_us,
                        Event::CaptureEnded {
                            reason,
                            exit_code,
                            signal,
                        },
                    )
                    .line(),
            },
            Input::Oversized(direction) => Encoded {
                set_agent: None,
                record: self
                    .record(
                        observation.sequence,
                        observation.timestamp_us,
                        Event::unparsed(direction, FrameError::FrameTooLarge),
                    )
                    .line(),
            },
            Input::Incomplete(direction) => Encoded {
                set_agent: None,
                record: self
                    .record(
                        observation.sequence,
                        observation.timestamp_us,
                        Event::unparsed(direction, FrameError::InvalidMessage),
                    )
                    .line(),
            },
            Input::Message(direction, bytes) => {
                let invalid = || Event::unparsed(direction, FrameError::InvalidMessage);
                let Ok(mut body) = serde_json::from_slice::<Value>(&bytes) else {
                    return Encoded {
                        set_agent: None,
                        record: self.record(observation.sequence, observation.timestamp_us, invalid()).line(),
                    };
                };
                let Some(message_type) = MessageType::classify(&body) else {
                    return Encoded {
                        set_agent: None,
                        record: self.record(observation.sequence, observation.timestamp_us, invalid()).line(),
                    };
                };
                if self.agent.is_none()
                    && matches!(direction, Direction::ClientToServer)
                    && body.get("method").and_then(Value::as_str) == Some("initialize")
                    && let Some(detected) = body
                        .pointer("/params/clientInfo/name")
                        .and_then(Value::as_str)
                        .and_then(crate::agent::normalize_client_name)
                {
                    set_agent = self.set_agent_line(&detected);
                    self.agent = Some(detected);
                }
                let payload_bytes = bytes.len();
                if self.include_payloads {
                    redact(&mut body);
                }
                let mut message = Message::new(direction, message_type, &body, payload_bytes);
                if self.include_payloads {
                    message.payload = Some(&body);
                    message.payload_status = PayloadStatus::Included;
                }
                let mut record = self.record(
                    observation.sequence,
                    observation.timestamp_us,
                    Event::Message(message),
                );
                if let Some(line) = record.line() {
                    return Encoded {
                        set_agent,
                        record: Some(line),
                    };
                }
                if let Event::Message(message) = &mut record.event
                    && message.payload.take().is_some()
                {
                    message.payload_status = PayloadStatus::TooLarge;
                    if let Some(line) = record.line() {
                        return Encoded {
                            set_agent,
                            record: Some(line),
                        };
                    }
                }
                record.event = Event::unparsed(direction, FrameError::FrameTooLarge);
                Encoded {
                    set_agent,
                    record: record.line(),
                }
            }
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
            agent: self.agent.as_deref(),
            event,
        }
    }

    fn set_agent_line(&self, agent: &str) -> Option<Vec<u8>> {
        let message = SetAgent {
            kind: "set_agent",
            version: 1,
            capture_id: &self.capture_id,
            agent,
        };
        let mut line = LimitedLine(Vec::with_capacity(128));
        serde_json::to_writer(&mut line, &message).ok()?;
        let LimitedLine(mut bytes) = line;
        append_bounded(&mut bytes, b"\n", MAX_RECORD_BYTES + 1);
        Some(bytes)
    }
}

#[derive(Serialize)]
struct SetAgent<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    version: u8,
    capture_id: &'a str,
    agent: &'a str,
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
    fn new(direction: Direction, message_type: MessageType, body: &'a Value, payload_bytes: usize) -> Self {
        let rpc_id = body.get("id");
        let method = body.get("method");
        let result = body.get("result");
        let method = method.and_then(Value::as_str);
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
            for (key, value) in object.iter_mut() {
                if secret_field(key) {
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
                | b"setcookie"
                | b"token"
                | b"idtoken"
                | b"githubtoken"
        )
    {
        return true;
    }
    const SECRET_SUFFIXES: &[&[u8]] = &[
        b"apikey",
        b"password",
        b"secret",
        b"secretkey",
        b"secretaccesskey",
        b"privatekey",
        b"passphrase",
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
        let line = encoder
            .encode(Observation {
                sequence: 1,
                timestamp_us: 42,
                input: Input::Message(Direction::ClientToServer, json.to_vec()),
            })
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
            br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fetch","arguments":{"X-Api-Key":"k1","nested":[{"Secret_Access_Key":"k2"}],"page_token":"keep"}}}"#,
        );
        assert_eq!(record["event"]["payload_status"], "included");
        let args = &record["event"]["payload"]["params"]["arguments"];
        assert_eq!(args["X-Api-Key"], REDACTED);
        assert_eq!(args["nested"][0]["Secret_Access_Key"], REDACTED);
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
