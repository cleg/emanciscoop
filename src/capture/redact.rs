//! Preserved payload redaction logic for future optional use (test-only in Scoop v2).

use serde_json::Value;

const REDACTED: &str = "[REDACTED]";

pub(crate) fn redact(value: &mut Value) {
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

pub(crate) fn secret_field(key: &str) -> bool {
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
    use serde_json::json;

    #[test]
    fn redacts_exact_secret_keys_nested() {
        let mut body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "fetch",
                "arguments": {
                    "X-Api-Key": "k1",
                    "nested": [{"Secret_Access_Key": "k2"}],
                    "headers": [{"name": "Authorization", "value": "Bearer xyz"}],
                    "page_token": "keep"
                }
            }
        });
        redact(&mut body);
        let args = &body["params"]["arguments"];
        assert_eq!(args["X-Api-Key"], REDACTED);
        assert_eq!(args["nested"][0]["Secret_Access_Key"], REDACTED);
        assert_eq!(args["headers"][0]["value"], REDACTED);
        assert_eq!(args["page_token"], "keep");
    }

    #[test]
    fn distinguishes_secret_suffixes_and_exact_names() {
        assert!(secret_field("Authorization"));
        assert!(secret_field("x_api_key"));
        assert!(secret_field("access_token"));
        assert!(secret_field("dbPassword"));
        assert!(!secret_field("page_token"));
        assert!(!secret_field("nextToken"));
        assert!(!secret_field("username"));
    }
}
