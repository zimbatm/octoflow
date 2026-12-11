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
    /// the ids of every involved user, the sender first
    pub users: Vec<u64>,
    /// the head commit of a pull request or of a CI event
    pub head_sha: String,
    /// the pull requests that a CI event names
    pub prs: Vec<u32>,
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
        f.number = number(n);
    }

    // every involved user: the sender, the author, the assignees, the
    // requested reviewers, the authors of a comment and of a review, and
    // the members of a team
    let mut users: Vec<u64> = Vec::new();
    let mut user = |account: Option<&Value>| {
        let id = account
            .and_then(|a| a.get("id"))
            .map(|i| id(Some(i)))
            .and_then(|i| i.parse::<u64>().ok());
        if let Some(id) = id.filter(|id| !users.contains(id)) {
            users.push(id);
        }
    };
    let each = |list: Option<&Value>| list.and_then(Value::as_array).cloned().unwrap_or_default();
    user(v.get("sender"));
    if let Some(h) = holder {
        user(h.get("user"));
        for a in each(h.get("assignees")) {
            user(Some(&a));
        }
        for a in each(h.get("requested_reviewers")) {
            user(Some(&a));
        }
    }
    if matches!(event, "team" | "team_add") {
        for a in each(v.get("team").and_then(|t| t.get("members"))) {
            user(Some(&a));
        }
    }
    user(v.get("comment").and_then(|c| c.get("user")));
    user(v.get("review").and_then(|r| r.get("user")));
    f.users = users;

    // the head commit: what ties a CI event to its pull request
    let ci = match event {
        "check_run" | "check_suite" | "workflow_run" | "workflow_job" => v.get(event),
        _ => None,
    };
    f.head_sha = if is_pr_type(event) {
        text(
            holder
                .and_then(|h| h.get("head"))
                .and_then(|h| h.get("sha")),
        )
    } else if event == "status" {
        text(v.get("sha"))
    } else {
        text(ci.and_then(|c| c.get("head_sha")))
    };
    // GitHub names the pull requests of a CI event, unless they come from
    // a fork. One whose base is another repository is not of this one.
    for pr in each(ci.and_then(|c| c.get("pull_requests"))) {
        let base = id(pr
            .get("base")
            .and_then(|b| b.get("repo"))
            .and_then(|r| r.get("id")));
        // a number that is too large is no pull request, and not one
        // with the low bits of that number
        let n = u32::try_from(pr.get("number").map(number).unwrap_or(0)).unwrap_or(0);
        if n > 0
            && (base.is_empty() || base == f.repository_id)
            && f.prs.len() < 16
            && !f.prs.contains(&n)
        {
            f.prs.push(n);
        }
    }
    Ok(f)
}

fn number(n: &Value) -> u64 {
    match n {
        Value::Number(n) => n.as_u64().unwrap_or(0),
        Value::String(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}

pub fn is_ci_type(event: &str) -> bool {
    matches!(
        event,
        "check_run" | "check_suite" | "workflow_run" | "workflow_job" | "status"
    )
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
    fn extract_reads_the_users_and_the_link_of_a_ci_event() {
        let p = br#"{"sender":{"id":2},"pull_request":{"number":7,"user":{"id":3},"head":{"sha":"abc"},
            "assignees":[{"id":4},{"id":2}],"requested_reviewers":[{"id":5}]},"review":{"user":{"id":6}},
            "repository":{"id":111}}"#;
        let f = extract("pull_request_review", p).unwrap();
        assert_eq!(f.users, vec![2, 3, 4, 5, 6]);
        assert_eq!(f.head_sha, "abc");

        let p = br#"{"repository":{"id":111},"check_run":{"head_sha":"abc","pull_requests":[
            {"number":7,"base":{"repo":{"id":111}}},{"number":9,"base":{"repo":{"id":222}}},{"number":7}]}}"#;
        let f = extract("check_run", p).unwrap();
        assert_eq!((f.head_sha.as_str(), f.prs.clone()), ("abc", vec![7]));
        assert_eq!(
            extract("status", br#"{"sha":"def"}"#).unwrap().head_sha,
            "def"
        );
        assert_eq!(extract("push", br#"{"sha":"def"}"#).unwrap().head_sha, "");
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
