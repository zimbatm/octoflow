use anyhow::{Context, Result};
use serde_json::Value;

/// What the receiver stores for one delivery. The payload is the body of
/// the request, unchanged.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub seq: u64,
    pub received_at_ms: i64,
    pub id: String,
    pub event: String,
    pub hook_id: String,
    pub hook_installation: String,
    pub payload: Vec<u8>,
}

/// The routing fields, read from the payload.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Fields {
    pub action: String,
    pub repository: String,
    pub repository_id: String,
    pub organization: String,
    pub organization_id: String,
    pub sender: String,
    pub sender_id: String,
    /// pull request or issue number; 0 when the event has none.
    pub number: u64,
    /// the git ref of a push, create or delete; empty when there is none
    pub git_ref: String,
}

fn text(v: Option<&Value>) -> String {
    v.and_then(Value::as_str).unwrap_or_default().to_string()
}

// GitHub ids are integers, as a number or as a string; anything else is
// kept out of the index.
fn id(v: Option<&Value>) -> String {
    let s = match v {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) => s.clone(),
        _ => return String::new(),
    };
    if !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()) {
        s
    } else {
        String::new()
    }
}

pub fn is_pr_type(event: &str) -> bool {
    matches!(
        event,
        "pull_request" | "pull_request_review" | "pull_request_review_comment"
    )
}

pub fn is_issue_type(event: &str) -> bool {
    matches!(event, "issues" | "issue_comment")
}

/// Lenient about shape: a field of an unexpected type is skipped. Only
/// invalid JSON is an error.
pub fn extract(event: &str, payload: &[u8]) -> Result<Fields> {
    let v: Value = serde_json::from_slice(payload).context("payload is not JSON")?;
    let mut f = Fields {
        action: text(v.get("action")),
        git_ref: text(v.get("ref")),
        ..Default::default()
    };
    if let Some(r) = v.get("repository").filter(|r| r.is_object()) {
        f.repository = text(r.get("full_name"));
        f.repository_id = id(r.get("id"));
        if let Some(o) = r.get("owner").filter(|o| o.is_object()) {
            f.organization = text(o.get("login"));
            f.organization_id = id(o.get("id"));
        }
    }
    if let Some(s) = v.get("sender").filter(|s| s.is_object()) {
        f.sender = text(s.get("login"));
        f.sender_id = id(s.get("id"));
    }
    if let Some(o) = v.get("organization").filter(|o| o.is_object()) {
        f.organization = text(o.get("login"));
        f.organization_id = id(o.get("id"));
    }
    let holder = if is_pr_type(event) {
        v.get("pull_request")
    } else if is_issue_type(event) {
        v.get("issue")
    } else {
        None
    };
    if let Some(n) = holder.and_then(|h| h.get("number")) {
        f.number = match n {
            Value::Number(n) => n.as_u64().unwrap_or(0),
            Value::String(s) => s.parse().unwrap_or(0),
            _ => 0,
        };
    }
    Ok(f)
}

pub fn rfc3339(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// The JSON message of the SSE API, on one line.
pub fn to_json(e: &Event, f: &Fields, with_payload: bool) -> String {
    let mut out = String::with_capacity(if with_payload {
        e.payload.len() + 512
    } else {
        512
    });
    let mut first = true;
    let mut put = |out: &mut String, key: &str, val: &str, always: bool| {
        if val.is_empty() && !always {
            return;
        }
        out.push(if first { '{' } else { ',' });
        first = false;
        out.push_str(&serde_json::to_string(key).unwrap());
        out.push(':');
        out.push_str(&serde_json::to_string(val).unwrap());
    };
    put(&mut out, "id", &e.id, true);
    put(&mut out, "event", &e.event, true);
    put(&mut out, "action", &f.action, false);
    put(&mut out, "hook_id", &e.hook_id, false);
    put(&mut out, "hook_installation", &e.hook_installation, false);
    put(&mut out, "received_at", &rfc3339(e.received_at_ms), true);
    put(&mut out, "repository", &f.repository, false);
    put(&mut out, "repository_id", &f.repository_id, false);
    put(&mut out, "organization", &f.organization, false);
    put(&mut out, "organization_id", &f.organization_id, false);
    put(&mut out, "sender", &f.sender, false);
    put(&mut out, "sender_id", &f.sender_id, false);
    if with_payload {
        out.push_str(",\"payload\":");
        // an SSE data field is one line; GitHub sends compact JSON, a
        // restored or hand-made payload may not be.
        if e.payload.iter().any(|&b| b == b'\n' || b == b'\r') {
            let v: Value = serde_json::from_slice(&e.payload).unwrap_or(Value::Null);
            out.push_str(&v.to_string());
        } else {
            out.push_str(&String::from_utf8_lossy(&e.payload));
        }
    }
    out.push('}');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_reads_the_routing_fields() {
        let p = br#"{"action":"opened","pull_request":{"number":7},
            "repository":{"id":111,"full_name":"NixOS/nixpkgs","owner":{"login":"x","id":"9"}},
            "organization":{"login":"NixOS","id":487568},"sender":{"login":"zimbatm","id":2}}"#;
        let f = extract("pull_request", p).unwrap();
        assert_eq!(f.action, "opened");
        assert_eq!(f.repository_id, "111");
        assert_eq!(f.organization, "NixOS");
        assert_eq!(f.organization_id, "487568");
        assert_eq!(f.sender_id, "2");
        assert_eq!(f.number, 7);
    }

    #[test]
    fn extract_skips_fields_of_another_shape() {
        let f = extract(
            "push",
            br#"{"repository":"x","sender":{"id":"abc"},"action":3}"#,
        )
        .unwrap();
        assert_eq!(f, Fields::default());
        assert!(extract("push", b"{").is_err());
    }

    #[test]
    fn json_is_one_line_and_omits_empty_fields() {
        let e = Event {
            seq: 1,
            received_at_ms: 1_796_000_000_123,
            id: "d1".into(),
            event: "push".into(),
            hook_id: String::new(),
            hook_installation: String::new(),
            payload: b"{\n\"a\": 1}".to_vec(),
        };
        let j = to_json(&e, &Fields::default(), true);
        assert!(!j.contains('\n'));
        assert!(j.contains(r#""payload":{"a":1}"#));
        assert!(!j.contains("hook_id"));
        assert!(!to_json(&e, &Fields::default(), false).contains("payload"));
    }
}
