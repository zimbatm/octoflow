//! The Atom feed of a route, and the OPML list of the feeds of a site.
//! All text of an event comes from GitHub users: it goes through `esc`.

use crate::event::{rfc3339, Event, Fields};
use serde_json::Value;

/// Event types that a feed leaves out unless `type` asks for them: one
/// pull request gives hundreds of them, and they bury the rest.
pub const MACHINE_TYPES: [&str; 7] = [
    "check_run",
    "check_suite",
    "workflow_run",
    "workflow_job",
    "status",
    "deployment",
    "deployment_status",
];

const PUSH_COMMITS: usize = 2048;
const TITLE_CHARS: usize = 200;
const SUMMARY_CHARS: usize = 1000;

pub struct Item {
    pub id: String,
    pub title: String,
    /// empty when the event has no page on GitHub
    pub link: String,
    pub updated_ms: i64,
    pub author: String,
    pub event: String,
    pub action: String,
    /// a pull request that was closed with a merge
    pub merged: bool,
    pub repository: String,
    pub summary: String,
}

pub struct Meta<'a> {
    pub title: &'a str,
    pub self_url: &'a str,
    pub site_url: &'a str,
}

/// XML 1.0 has no escape for most control characters: they are left out.
fn esc(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\t' | '\n' => out.push(c),
            c if (c as u32) < 0x20 || (0x7f..=0x9f).contains(&(c as u32)) => {}
            '\u{fffe}' | '\u{ffff}' => {}
            c => out.push(c),
        }
    }
}

fn tag(out: &mut String, indent: &str, name: &str, text: &str) {
    out.push_str(indent);
    out.push('<');
    out.push_str(name);
    out.push('>');
    esc(out, text);
    out.push_str("</");
    out.push_str(name);
    out.push_str(">\n");
}

/// At most `chars` characters, the mark of the cut with them.
fn cut(s: &str, chars: usize) -> String {
    let s = s.trim();
    if s.chars().nth(chars).is_none() {
        return s.to_string();
    }
    let kept: String = s.chars().take(chars.saturating_sub(1)).collect();
    format!("{}…", kept.trim_end())
}

fn first_line(s: &str) -> String {
    cut(s.trim().lines().next().unwrap_or(""), TITLE_CHARS)
}

fn text(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}

fn number(v: &Value) -> String {
    match v {
        Value::Number(n) => n.to_string(),
        _ => "?".into(),
    }
}

fn words(s: &str) -> String {
    s.replace('_', " ")
}

fn capital(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(first) => first.to_uppercase().chain(c).collect(),
        None => String::new(),
    }
}

fn by(who: &str) -> String {
    if who.is_empty() {
        String::new()
    } else {
        format!(" by {who}")
    }
}

/// "who did" at the start of a title; GitHub when the event names no one.
fn actor(who: &str) -> &str {
    if who.is_empty() {
        "GitHub"
    } else {
        who
    }
}

fn with_title(head: String, title: &str) -> String {
    let title = first_line(title);
    if title.is_empty() {
        head
    } else {
        format!("{head}: {title}")
    }
}

/// The result of a CI event: how it ended, or where it is.
fn outcome(v: &Value) -> &str {
    match text(&v["conclusion"]) {
        "" => text(&v["status"]),
        done => done,
    }
}

fn is_merged(event: &str, action: &str, v: &Value) -> bool {
    event == "pull_request" && action == "closed" && v["pull_request"]["merged"] == true
}

fn title(event: &str, action: &str, who: &str, repo: &str, v: &Value) -> String {
    let did = words(action);
    let title = match event {
        "pull_request" | "issues" => {
            let (kind, holder) = if event == "issues" {
                ("Issue", &v["issue"])
            } else {
                ("PR", &v["pull_request"])
            };
            let reviewer = match text(&v["requested_reviewer"]["login"]) {
                "" => format!("team {}", text(&v["requested_team"]["name"])),
                login => login.to_string(),
            };
            let what = match action {
                "" => String::new(),
                "closed" if is_merged(event, action, v) => format!(" merged{}", by(who)),
                "labeled" | "unlabeled" => format!(" {action} {}", text(&v["label"]["name"])),
                "review_requested" => format!(": review requested from {reviewer}"),
                "review_request_removed" => format!(": review request removed for {reviewer}"),
                "assigned" => format!(" assigned to {}", text(&v["assignee"]["login"])),
                "unassigned" => format!(" unassigned from {}", text(&v["assignee"]["login"])),
                "synchronize" => format!(" updated{}", by(who)),
                "ready_for_review" | "converted_to_draft" => format!(" {did}"),
                "enqueued" => " entered the merge queue".into(),
                "dequeued" => " left the merge queue".into(),
                _ => format!(" {did}{}", by(who)),
            };
            with_title(
                format!("{kind} #{}{what}", number(&holder["number"])),
                text(&holder["title"]),
            )
        }
        "issue_comment" => {
            let issue = &v["issue"];
            // GitHub sends a comment on a pull request as one on an issue
            let kind = if issue["pull_request"].is_object() {
                "PR"
            } else {
                "issue"
            };
            let did = match action {
                "created" | "" => "commented on".into(),
                other => format!("{} a comment on", words(other)),
            };
            with_title(
                format!("{} {did} {kind} #{}", actor(who), number(&issue["number"])),
                text(&issue["title"]),
            )
        }
        "pull_request_review" => {
            let pr = &v["pull_request"];
            let n = number(&pr["number"]);
            let head = match (action, text(&v["review"]["state"])) {
                ("submitted", "approved") => format!("{} approved PR #{n}", actor(who)),
                ("submitted", "changes_requested") => {
                    format!("{} requested changes on PR #{n}", actor(who))
                }
                ("submitted", _) | ("", _) => format!("{} reviewed PR #{n}", actor(who)),
                _ => format!("Review of PR #{n} {did}{}", by(who)),
            };
            with_title(head, text(&pr["title"]))
        }
        "pull_request_review_comment" => {
            let pr = &v["pull_request"];
            let did = match action {
                "created" | "" => "commented on".into(),
                other => format!("{} a comment on", words(other)),
            };
            with_title(
                format!(
                    "{} {did} the code of PR #{}",
                    actor(who),
                    number(&pr["number"])
                ),
                text(&pr["title"]),
            )
        }
        "pull_request_review_thread" => with_title(
            format!(
                "Review thread of PR #{} {did}{}",
                number(&v["pull_request"]["number"]),
                by(who)
            ),
            text(&v["pull_request"]["title"]),
        ),
        "push" => {
            let full = text(&v["ref"]);
            let place = match full.strip_prefix("refs/tags/") {
                Some(name) => format!("tag {name}"),
                None => full.strip_prefix("refs/heads/").unwrap_or(full).to_string(),
            };
            if v["deleted"] == true {
                return format!("{} deleted {place}", actor(who));
            }
            let n = v["commits"].as_array().map_or(0, Vec::len);
            let pushed = if v["forced"] == true {
                "force-pushed"
            } else {
                "pushed"
            };
            let count = match n {
                0 => String::new(),
                1 => " 1 commit".into(),
                // GitHub lists that many commits of a push at most
                n if n >= PUSH_COMMITS => format!(" {PUSH_COMMITS} or more commits"),
                n => format!(" {n} commits"),
            };
            with_title(
                format!("{} {pushed}{count} to {place}", actor(who)),
                text(&v["head_commit"]["message"]),
            )
        }
        "create" | "delete" => format!(
            "{} {} {event}d{}",
            capital(text(&v["ref_type"])),
            text(&v["ref"]),
            by(who)
        ),
        "release" => {
            let release = &v["release"];
            let (tag, name) = (text(&release["tag_name"]), text(&release["name"]));
            let head = format!("Release {tag} {did}");
            if name == tag {
                head
            } else {
                with_title(head, name)
            }
        }
        "fork" => format!(
            "{} forked {repo} to {}",
            actor(who),
            text(&v["forkee"]["full_name"])
        ),
        "discussion" => with_title(
            format!(
                "Discussion #{} {did}{}",
                number(&v["discussion"]["number"]),
                by(who)
            ),
            text(&v["discussion"]["title"]),
        ),
        "discussion_comment" => {
            let did = match action {
                "created" | "" => "commented on".into(),
                other => format!("{} a comment on", words(other)),
            };
            with_title(
                format!(
                    "{} {did} discussion #{}",
                    actor(who),
                    number(&v["discussion"]["number"])
                ),
                text(&v["discussion"]["title"]),
            )
        }
        "merge_group" => format!(
            "Merge queue: {} {did}",
            text(&v["merge_group"]["head_ref"]).trim_start_matches("refs/heads/")
        ),
        "workflow_run" => {
            let run = &v["workflow_run"];
            format!(
                "Workflow {} {} on {}",
                text(&run["name"]),
                words(outcome(run)),
                text(&run["head_branch"])
            )
        }
        "workflow_job" => format!(
            "Job {} {}",
            text(&v["workflow_job"]["name"]),
            words(outcome(&v["workflow_job"]))
        ),
        "check_run" => format!(
            "Check {} {}",
            text(&v["check_run"]["name"]),
            words(outcome(&v["check_run"]))
        ),
        "check_suite" => {
            let suite = &v["check_suite"];
            let place = match text(&suite["head_branch"]) {
                "" => text(&suite["head_sha"]).chars().take(7).collect(),
                branch => branch.to_string(),
            };
            format!("Check suite {} on {place}", words(outcome(suite)))
        }
        "status" => format!("Status {}: {}", text(&v["context"]), text(&v["state"])),
        // GitHub names a star "watch" in this event
        "star" | "watch" if action != "deleted" => format!("{} starred {repo}", actor(who)),
        "star" => format!("{} removed a star from {repo}", actor(who)),
        _ => format!("{} {did}{}", capital(&words(event)), by(who)),
    };
    // a field that is not there leaves two spaces
    title.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn link(event: &str, v: &Value) -> String {
    let (pr, issue, comment) = (
        &v["pull_request"]["html_url"],
        &v["issue"]["html_url"],
        &v["comment"]["html_url"],
    );
    let places: &[&Value] = match event {
        "pull_request" | "pull_request_review_thread" => &[pr],
        "pull_request_review" => &[&v["review"]["html_url"], pr],
        "pull_request_review_comment" => &[comment, pr],
        "issues" => &[issue],
        "issue_comment" => &[comment, issue],
        "commit_comment" => &[comment],
        // the comparison of a push that deleted its branch has no end
        "push" if v["deleted"] == true => &[],
        "push" => &[&v["compare"]],
        "release" => &[&v["release"]["html_url"]],
        "fork" => &[&v["forkee"]["html_url"]],
        "discussion" => &[&v["discussion"]["html_url"]],
        "discussion_comment" => &[comment, &v["discussion"]["html_url"]],
        "workflow_run" => &[&v["workflow_run"]["html_url"]],
        "workflow_job" => &[&v["workflow_job"]["html_url"]],
        "check_run" => &[&v["check_run"]["html_url"]],
        _ => &[],
    };
    // Only a link that GitHub gave as https goes into an href, and only
    // one that is an address as it stands. The target of a status is of
    // the CI system that set it, anywhere on the internet: not a link of
    // a feed.
    places
        .iter()
        .copied()
        .chain([&v["repository"]["html_url"]])
        .map(text)
        .find(|url| is_address(url))
        .unwrap_or("")
        .to_string()
}

/// A page on github.com. A link of a feed goes nowhere else: with a
/// name and a password in front of another host, an address can begin
/// as one of GitHub and lead away from it.
fn is_address(url: &str) -> bool {
    url.strip_prefix("https://github.com/").is_some_and(|rest| {
        rest.bytes()
            .all(|b| b.is_ascii_graphic() && !b"\"<>\\^`{|}".contains(&b))
    })
}

fn summary(event: &str, action: &str, v: &Value) -> String {
    let body = match (event, action) {
        ("pull_request", "opened") => text(&v["pull_request"]["body"]).to_string(),
        ("issues", "opened") => text(&v["issue"]["body"]).to_string(),
        ("discussion", "created") => text(&v["discussion"]["body"]).to_string(),
        ("release", _) => text(&v["release"]["body"]).to_string(),
        ("pull_request_review", _) => text(&v["review"]["body"]).to_string(),
        (
            "issue_comment"
            | "pull_request_review_comment"
            | "discussion_comment"
            | "commit_comment",
            _,
        ) => text(&v["comment"]["body"]).to_string(),
        ("push", _) => v["commits"]
            .as_array()
            .map(|commits| {
                commits
                    .iter()
                    .map(|c| first_line(text(&c["message"])))
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default(),
        _ => String::new(),
    };
    cut(&body, SUMMARY_CHARS)
}

/// `with_repo`: the feed is of more than one repository, and a title
/// must say which.
pub fn item(e: &Event, f: &Fields, with_repo: bool) -> Item {
    let v: Value = serde_json::from_slice(&e.payload).unwrap_or(Value::Null);
    let mut title = title(&e.event, &f.action, &f.sender, &f.repository, &v);
    if with_repo && !f.repository.is_empty() {
        title = format!("{}: {title}", f.repository);
    }
    Item {
        id: e.id.clone(),
        title,
        link: link(&e.event, &v),
        updated_ms: e.received_at_ms,
        author: f.sender.clone(),
        event: e.event.clone(),
        action: f.action.clone(),
        merged: is_merged(&e.event, &f.action, &v),
        repository: f.repository.clone(),
        summary: summary(&e.event, &f.action, &v),
    }
}

/// An Atom id is an IRI. A delivery id of GitHub is a UUID.
fn entry_id(delivery: &str) -> String {
    let b = delivery.as_bytes();
    let uuid = b.len() == 36
        && b.iter().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => *c == b'-',
            _ => c.is_ascii_hexdigit(),
        });
    if uuid {
        return format!("urn:uuid:{}", delivery.to_ascii_lowercase());
    }
    let mut out = String::from("urn:octoflow:delivery:");
    for c in delivery.bytes() {
        if c.is_ascii_alphanumeric() || b"._-".contains(&c) {
            out.push(c as char);
        } else {
            out.push_str(&format!("%{c:02X}"));
        }
    }
    out
}

fn is_login(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
}

/// The newest item is the first.
pub fn atom(meta: &Meta, items: &[Item]) -> String {
    let mut out = String::with_capacity(1024 + items.len() * 1024);
    out.push_str("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
    out.push_str("<feed xmlns=\"http://www.w3.org/2005/Atom\">\n");
    tag(&mut out, "  ", "title", meta.title);
    tag(&mut out, "  ", "id", meta.self_url);
    out.push_str("  <link rel=\"self\" type=\"application/atom+xml\" href=\"");
    esc(&mut out, meta.self_url);
    out.push_str("\"/>\n  <link rel=\"alternate\" type=\"text/html\" href=\"");
    esc(&mut out, meta.site_url);
    out.push_str("\"/>\n");
    // the time of the newest event, so that a feed with no new event is
    // the same document
    tag(
        &mut out,
        "  ",
        "updated",
        &rfc3339(items.first().map_or(0, |i| i.updated_ms)),
    );
    out.push_str("  <generator uri=\"https://github.com/zimbatm/octoflow\">Octoflow</generator>\n");
    for item in items {
        out.push_str("  <entry>\n");
        tag(&mut out, "    ", "id", &entry_id(&item.id));
        tag(&mut out, "    ", "title", &item.title);
        tag(&mut out, "    ", "updated", &rfc3339(item.updated_ms));
        out.push_str("    <author>\n");
        tag(&mut out, "      ", "name", actor(&item.author));
        if is_login(&item.author) {
            tag(
                &mut out,
                "      ",
                "uri",
                &format!("https://github.com/{}", item.author),
            );
        }
        out.push_str("    </author>\n");
        if !item.link.is_empty() {
            out.push_str("    <link rel=\"alternate\" type=\"text/html\" href=\"");
            esc(&mut out, &item.link);
            out.push_str("\"/>\n");
        }
        for term in [&item.event, &item.action, &item.repository] {
            if !term.is_empty() {
                out.push_str("    <category term=\"");
                esc(&mut out, term);
                out.push_str("\"/>\n");
            }
        }
        if item.link.is_empty() {
            // Atom wants a link or a content in each entry
            let said = if item.summary.is_empty() {
                &item.title
            } else {
                &item.summary
            };
            out.push_str("    <content type=\"text\">");
            esc(&mut out, said);
            out.push_str("</content>\n");
        } else if !item.summary.is_empty() {
            tag(&mut out, "    ", "summary", &item.summary);
        }
        out.push_str("  </entry>\n");
    }
    out.push_str("</feed>\n");
    out
}

/// The feed path of a stream path: `/events/repo/1` to `/feed/repo/1`.
pub fn path_of(stream: &str) -> String {
    format!("/feed{}", stream.strip_prefix("/events").unwrap_or(""))
}

/// The feeds that a reader can import in one step: one for each stream
/// of the site, and for a repository or an organization the selections
/// that people ask for.
pub fn opml(title: &str, base: &str, streams: &[(String, String)]) -> String {
    let mut out =
        String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<opml version=\"2.0\">\n");
    out.push_str("  <head>\n");
    tag(&mut out, "    ", "title", title);
    out.push_str("  </head>\n  <body>\n");
    let mut outline = |label: &str, path: &str, query: &str| {
        out.push_str("    <outline type=\"rss\" text=\"");
        esc(&mut out, label);
        out.push_str("\" xmlUrl=\"");
        esc(&mut out, &format!("{base}{path}{query}"));
        out.push_str("\" htmlUrl=\"");
        esc(&mut out, &format!("{base}/"));
        out.push_str("\"/>\n");
    };
    // a stream of the site with parameters has no feed of that address
    let plain = |stream: &&(String, String)| {
        let path = stream.1.as_str();
        (path == "/events" || path.starts_with("/events/")) && !path.contains(['?', '#'])
    };
    if !streams.iter().any(|s| plain(&s)) {
        outline("All events", "/feed", "");
    }
    for (label, stream) in streams.iter().filter(plain) {
        let path = path_of(stream);
        outline(label, &path, "");
        if stream.starts_with("/events/repo/") || stream.starts_with("/events/org/") {
            for (what, query) in [
                ("new pull requests", "?type=pull_request&action=opened"),
                ("merged pull requests", "?type=pull_request&action=merged"),
                ("new issues", "?type=issues&action=opened"),
                ("releases", "?type=release"),
            ] {
                outline(&format!("{label}: {what}"), &path, query);
            }
        }
    }
    out.push_str("  </body>\n</opml>\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::extract;

    fn made(event: &str, payload: &str) -> Item {
        let e = Event {
            seq: 1,
            received_at_ms: 1_796_000_000_123,
            id: "3F2504E0-4F89-11D3-9A0C-0305E82C3301".into(),
            event: event.into(),
            hook_id: String::new(),
            hook_installation: String::new(),
            payload: payload.as_bytes().to_vec(),
        };
        let f = extract(event, &e.payload).unwrap();
        item(&e, &f, false)
    }

    fn titled(event: &str, payload: &str) -> String {
        made(event, payload).title
    }

    const PR: &str = r#""pull_request":{"number":7,"title":"fix the build\nmore","merged":true,
        "html_url":"https://github.com/o/r/pull/7","body":"the body"},
        "repository":{"id":1,"full_name":"o/r","html_url":"https://github.com/o/r"},
        "sender":{"login":"alice","id":2}"#;

    #[test]
    fn titles_say_who_did_what() {
        let pr = |action: &str, more: &str| {
            titled(
                "pull_request",
                &format!(r#"{{"action":"{action}",{more}{PR}}}"#),
            )
        };
        assert_eq!(pr("opened", ""), "PR #7 opened by alice: fix the build");
        assert_eq!(pr("closed", ""), "PR #7 merged by alice: fix the build");
        assert_eq!(
            pr("labeled", r#""label":{"name":"backport"},"#),
            "PR #7 labeled backport: fix the build"
        );
        assert_eq!(
            pr(
                "review_requested",
                r#""requested_reviewer":{"login":"bob"},"#
            ),
            "PR #7: review requested from bob: fix the build"
        );
        assert_eq!(
            pr("review_requested", r#""requested_team":{"name":"core"},"#),
            "PR #7: review requested from team core: fix the build"
        );
        assert_eq!(
            pr("enqueued", ""),
            "PR #7 entered the merge queue: fix the build"
        );
        assert_eq!(
            titled(
                "pull_request_review",
                &format!(r#"{{"action":"submitted","review":{{"state":"approved"}},{PR}}}"#)
            ),
            "alice approved PR #7: fix the build"
        );
        assert_eq!(
            titled(
                "issue_comment",
                r#"{"action":"created","issue":{"number":9,"title":"t","pull_request":{}},"sender":{"login":"bob","id":3}}"#
            ),
            "bob commented on PR #9: t"
        );
        assert_eq!(
            titled(
                "issues",
                r#"{"action":"closed","issue":{"number":9,"title":"t"},"sender":{"login":"bob","id":3}}"#
            ),
            "Issue #9 closed by bob: t"
        );
        assert_eq!(
            titled(
                "push",
                r#"{"ref":"refs/heads/master","commits":[{"message":"a"},{"message":"b"}],
                    "head_commit":{"message":"b\n\nlong"},"sender":{"login":"bob","id":3}}"#
            ),
            "bob pushed 2 commits to master: b"
        );
        assert_eq!(
            titled(
                "push",
                &format!(
                    r#"{{"ref":"refs/heads/staging","commits":[{}],"sender":{{"login":"bob","id":3}}}}"#,
                    vec!["{}"; 2048].join(",")
                )
            ),
            "bob pushed 2048 or more commits to staging"
        );
        assert_eq!(
            titled(
                "discussion_comment",
                r#"{"action":"deleted","discussion":{"number":7,"title":"t"},"sender":{"login":"alice","id":2}}"#
            ),
            "alice deleted a comment on discussion #7: t"
        );
        assert_eq!(
            titled(
                "create",
                r#"{"ref":"25.11","ref_type":"tag","sender":{"login":"bob","id":3}}"#
            ),
            "Tag 25.11 created by bob"
        );
        assert_eq!(
            titled(
                "check_run",
                r#"{"action":"completed","check_run":{"name":"eval","status":"completed","conclusion":"failure"}}"#
            ),
            "Check eval failure"
        );
    }

    #[test]
    fn a_payload_of_another_shape_still_has_a_title() {
        assert_eq!(titled("pull_request", "{}"), "PR #?");
        assert_eq!(titled("push", r#"{"commits":3}"#), "GitHub pushed to");
        assert_eq!(titled("label", r#"{"action":"created"}"#), "Label created");
        let broken = Event {
            seq: 1,
            received_at_ms: 0,
            id: "x".into(),
            event: "team_add".into(),
            hook_id: String::new(),
            hook_installation: String::new(),
            payload: b"not json".to_vec(),
        };
        assert_eq!(item(&broken, &Fields::default(), false).title, "Team add");
    }

    #[test]
    fn the_item_has_the_link_the_summary_and_the_merge() {
        let merged = made("pull_request", &format!(r#"{{"action":"closed",{PR}}}"#));
        assert!(merged.merged);
        assert_eq!(merged.link, "https://github.com/o/r/pull/7");
        assert_eq!(merged.summary, "");
        let opened = made("pull_request", &format!(r#"{{"action":"opened",{PR}}}"#));
        assert!(!opened.merged);
        assert_eq!(opened.summary, "the body");

        let deleted = made(
            "push",
            r#"{"ref":"refs/heads/old","deleted":true,"commits":[],
                "compare":"https://github.com/o/r/compare/abc...000000000000",
                "repository":{"id":1,"html_url":"https://github.com/o/r"},"sender":{"login":"bob","id":3}}"#,
        );
        assert_eq!(deleted.title, "bob deleted old");
        assert_eq!(deleted.link, "https://github.com/o/r");

        // not https: the page of the repository, and without it no link
        let odd = made(
            "push",
            r#"{"compare":"javascript:alert(1)","repository":{"id":1,"html_url":"https://github.com/o/r"}}"#,
        );
        assert_eq!(odd.link, "https://github.com/o/r");
        assert_eq!(
            made(
                "push",
                r#"{"compare":"http://x","repository":{"html_url":"ftp://x"}}"#
            )
            .link,
            ""
        );

        let long = made(
            "issues",
            &format!(
                r#"{{"action":"opened","issue":{{"number":1,"title":"{}","body":"{}"}}}}"#,
                "é".repeat(300),
                "ü".repeat(1500)
            ),
        );
        assert_eq!(long.summary.chars().count(), SUMMARY_CHARS);
        assert!(long.summary.ends_with('…'));
        assert_eq!(
            long.title.chars().count(),
            "Issue #1 opened: ".len() + TITLE_CHARS
        );
        assert_eq!(cut("abc", 3), "abc");
        assert_eq!(cut("abcd", 3), "ab…");
        assert!(long.title.ends_with('…'));
    }

    #[test]
    fn the_document_escapes_the_text_of_github() {
        let mut hostile = made(
            "issues",
            r#"{"action":"opened","issue":{"number":1,"title":"</title><script>&\u0001\u000b]]>","body":"a\u0000b"},
                "sender":{"login":"eve\"<","id":3}}"#,
        );
        hostile.link = "https://github.com/o/r?a=1&b=\"2\"".into();
        let meta = Meta {
            title: "T & <co>",
            self_url: "https://x/feed?type=a&action=b",
            site_url: "https://x/",
        };
        let doc = atom(&meta, &[hostile]);
        assert!(doc.contains("<title>T &amp; &lt;co&gt;</title>"));
        assert!(doc.contains("<id>https://x/feed?type=a&amp;action=b</id>"));
        assert!(doc.contains(
            "<title>Issue #1 opened by eve&quot;&lt;: &lt;/title&gt;&lt;script&gt;&amp; ]]&gt;</title>"
        ));
        assert!(doc.contains("href=\"https://github.com/o/r?a=1&amp;b=&quot;2&quot;\""));
        assert!(doc.contains("<summary>ab</summary>"));
        assert!(doc.contains("<id>urn:uuid:3f2504e0-4f89-11d3-9a0c-0305e82c3301</id>"));
        assert!(doc.contains("<updated>2026-11-30T00:53:20.123000Z</updated>"));
        // the login is no login: a name, and no link to a profile
        assert!(doc.contains("<name>eve&quot;&lt;</name>"));
        assert!(!doc.contains("<uri>"));
        assert!(!doc.chars().any(|c| c < ' ' && c != '\n'));
        assert_eq!(doc.matches("<entry>").count(), 1);

        let empty = atom(&meta, &[]);
        assert!(empty.contains("<updated>1970-01-01T00:00:00.000000Z</updated>"));
        assert!(empty.ends_with("</feed>\n"));
    }

    #[test]
    fn an_id_that_is_no_uuid_is_still_an_iri() {
        assert_eq!(
            entry_id("delivery 1/é"),
            "urn:octoflow:delivery:delivery%201%2F%C3%A9"
        );
    }

    #[test]
    fn the_opml_lists_the_feeds_of_the_site() {
        let streams = vec![
            (
                "NixOS/nixpkgs".to_string(),
                "/events/repo/4542716".to_string(),
            ),
            ("a & b".to_string(), "/events/user/7".to_string()),
        ];
        let doc = opml("Octoflow", "https://x", &streams);
        assert_eq!(doc.matches("<outline ").count(), 6);
        assert!(doc.contains(
            r#"text="NixOS/nixpkgs: merged pull requests" xmlUrl="https://x/feed/repo/4542716?type=pull_request&amp;action=merged""#
        ));
        assert!(doc.contains(r#"text="a &amp; b" xmlUrl="https://x/feed/user/7""#));
        assert!(opml("Octoflow", "https://x", &[]).contains(r#"xmlUrl="https://x/feed""#));
    }

    #[test]
    fn an_entry_with_no_link_has_a_content_and_a_status_links_to_github() {
        let meta = Meta {
            title: "T",
            self_url: "https://x/feed",
            site_url: "https://x/",
        };
        let bare = made("team_add", r#"{"action":"added"}"#);
        assert_eq!(bare.link, "");
        let doc = atom(&meta, &[bare]);
        assert!(doc.contains("<content type=\"text\">Team add added</content>"));
        assert!(!doc.contains("rel=\"alternate\" type=\"text/html\" href=\"\""));

        // the target of a status is any address that a CI system chose
        let status = made(
            "status",
            r#"{"context":"ci","state":"success","target_url":"https://ci.example/1",
                "repository":{"id":1,"html_url":"https://github.com/o/r"}}"#,
        );
        assert_eq!(status.link, "https://github.com/o/r");
        for odd in [
            "https://",
            "https://?x",
            "https://github.com",
            "https://github.com@other.example/",
            "https://github.com.other.example/",
            "https://other.example/o/r",
            "https://github.com/a b",
            "https://github.com/a\"b",
            "https://github.com/a<b",
            "https://github.com/é",
        ] {
            assert!(!is_address(odd), "{odd}");
        }
        assert!(is_address(
            "https://github.com/o/r/pull/7#issuecomment-1?a=b&c=%20"
        ));
    }
}
