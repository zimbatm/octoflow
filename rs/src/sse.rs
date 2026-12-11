//! The read API: the routes of the SSE reference, over the store.

use crate::event::{rfc3339, to_json};
use crate::feed;
use crate::ingest::{listener, shutdown};
use crate::metrics;
use crate::store::{Filter, Msg, Store, Thread};
use anyhow::Result;
use axum::extract::{FromRequestParts, Path, Query, Request, State};
use axum::http::request::Parts;
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::sse::{Event as Frame, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const MAX_CLIENTS: usize = 1000;
// a chunk of the replay is in memory at once, and a slow client holds
// the frames of the channel: both are small because a payload is not
const CHUNK: usize = 16;
const QUEUE: usize = 8;

const FEED_ITEMS: usize = 50;
const FEED_ITEMS_MAX: usize = 200;
// with `action` a feed reads events until it has its items: at most this
// many and this many bytes of payloads, so that a rare action does not
// read the whole history
const FEED_SCAN: usize = 2000;
const FEED_BYTES: usize = 32 << 20;
// the events of one read. Small: the read looks at the bounds between
// two of them, and the newest events come first.
const FEED_GROUP: usize = 8;
// all the work for one request
const FEED_TIME: Duration = Duration::from_secs(20);
const FEED_QUERY: usize = 512;
const FEED_CACHE: &str = "public, max-age=0, s-maxage=60";
// a feed that is built reads up to FEED_SCAN payloads
const FEED_BUILDS: usize = 2;
const FEED_CHECKS: usize = 4;
const FEED_WAIT: Duration = Duration::from_secs(10);
// the addresses whose ETag is kept; some hundred bytes each
const FEED_ETAGS: usize = 4096;

/// What the index said when a feed was built: the count of its changes
/// that are not a new event, the newest event of the feed, whether the
/// feed of a pull request takes the comments on its number, and the
/// route with the ids that its names had.
type FeedState = (u64, Option<u64>, bool, String);

struct Api {
    store: Arc<Store>,
    data: PathBuf,
    clients: AtomicUsize,
    site: String,
    title: String,
    /// the streams of the landing page: label and path
    streams: Vec<(String, String)>,
    feeds: Arc<tokio::sync::Semaphore>,
    /// the feeds that were built, for the tests
    builds: AtomicUsize,
    checks: Arc<tokio::sync::Semaphore>,
    /// by the address of a feed: the ETag of its last document
    etags: Mutex<HashMap<String, (FeedState, String)>>,
    status: Mutex<Option<(Instant, String)>>,
    stop: tokio::sync::watch::Sender<bool>,
}

#[derive(Deserialize, Default)]
struct Params {
    last: Option<String>,
    since: Option<String>,
    #[serde(rename = "type")]
    types: Option<String>,
    action: Option<String>,
    payload: Option<String>,
    #[serde(rename = "ref")]
    refs: Option<String>,
}

fn json(status: StatusCode, body: String) -> Response {
    (
        status,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
        ],
        body,
    )
        .into_response()
}

fn error(status: StatusCode, message: &str) -> Response {
    json(status, serde_json::json!({ "error": message }).to_string())
}

/// What the routes read of a request, beside its path and parameters.
struct Head {
    headers: HeaderMap,
    uri: Uri,
}

impl<S: Send + Sync> FromRequestParts<S> for Head {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Infallible> {
        Ok(Head {
            headers: parts.headers.clone(),
            uri: parts.uri.clone(),
        })
    }
}

/// Every answer is for every origin, also an error and a 304: a page of
/// another site reads the streams and the feeds. A header that the page
/// sets, as Last-Event-ID or If-None-Match, makes the browser ask first.
/// `*` permits every header but Authorization, and the server takes no
/// credentials.
async fn cors(request: Request, next: Next) -> Response {
    let mut response = if request.method() == Method::OPTIONS {
        (
            StatusCode::NO_CONTENT,
            [
                (header::ACCESS_CONTROL_ALLOW_METHODS, "GET, HEAD, OPTIONS"),
                (header::ACCESS_CONTROL_ALLOW_HEADERS, "*"),
                (header::ACCESS_CONTROL_MAX_AGE, "86400"),
            ],
        )
            .into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("ETag"),
    );
    // The answers are data for programs, and not pages for a search
    // engine. A feed stays open for feed readers, so robots.txt does not
    // close it: this header keeps it out of an index.
    headers.insert("x-robots-tag", HeaderValue::from_static("noindex"));
    response
}

fn digits(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn list(s: &Option<String>) -> Vec<String> {
    s.as_deref()
        .unwrap_or("")
        .split(',')
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect()
}

/// An RFC 3339 time, or a duration back from now: 90m, 36h, 2d.
fn since_ms(s: &str, now: i64) -> Option<i64> {
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(t.timestamp_millis());
    }
    let unit = s.chars().last()?;
    let secs = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86400,
        _ => return None,
    };
    let n: i64 = digits(&s[..s.len() - 1])?.try_into().ok()?;
    Some(now - n.checked_mul(secs * 1000)?)
}

struct Client(Arc<Api>);

impl Drop for Client {
    fn drop(&mut self) {
        self.0.clients.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Queues a frame for the client. False when the client left, or when
/// the server stops: a client that does not read must not hold a stop.
async fn send(
    tx: &mpsc::Sender<Result<Frame, Infallible>>,
    stop: &mut tokio::sync::watch::Receiver<bool>,
    frame: Frame,
) -> bool {
    tokio::select! {
        sent = tx.send(Ok(frame)) => sent.is_ok(),
        _ = stop.changed() => false,
    }
}

enum Start {
    After(u64),
    Since(i64),
    Last(usize),
}

/// The filter of a route with the `type` and `ref` parameters, and the
/// actions of `action`.
fn narrowed(mut filter: Filter, params: &Params) -> Result<(Filter, Vec<String>), Box<Response>> {
    let types = list(&params.types);
    if types
        .iter()
        .any(|t| !t.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
    {
        return Err(Box::new(error(
            StatusCode::BAD_REQUEST,
            "type must be a list of event types",
        )));
    }
    if filter.types.is_empty() {
        filter.types = types;
    } else if !types.is_empty() {
        filter.types.retain(|t| types.contains(t));
        if filter.types.is_empty() {
            // the route and the parameter exclude each other
            filter.types.push(String::new());
        }
    }
    filter.refs = list(&params.refs);
    let is_ref = |r: &String| {
        r.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._/+-".contains(&b))
    };
    if !filter.refs.iter().all(is_ref) {
        return Err(Box::new(error(
            StatusCode::BAD_REQUEST,
            "ref must be a list of branch names or full refs",
        )));
    }
    Ok((filter, list(&params.action)))
}

async fn stream(
    api: Arc<Api>,
    name: String,
    filter: Filter,
    params: Params,
    head: Head,
) -> Response {
    let path = head.uri.path();
    if path == "/feed" || path.starts_with("/feed/") {
        return feed_of(api, name, filter, params, head).await;
    }
    let headers = head.headers;
    let with_payload = match params.payload.as_deref() {
        None => true,
        Some("none") => false,
        Some(_) => return error(StatusCode::BAD_REQUEST, "payload must be none"),
    };
    let (filter, actions) = match narrowed(filter, &params) {
        Ok(found) => found,
        Err(refused) => return *refused,
    };

    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(digits);
    let start = if let Some(id) = resume {
        Start::After(id)
    } else if let Some(since) = &params.since {
        match since_ms(since, chrono::Utc::now().timestamp_millis()) {
            Some(ts) => Start::Since(ts),
            None => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "since must be a time or a duration",
                )
            }
        }
    } else {
        match params.last.as_deref().map(str::parse::<usize>) {
            None => Start::Last(50),
            Some(Ok(n)) => Start::Last(n.min(1000)),
            Some(Err(_)) => return error(StatusCode::BAD_REQUEST, "last must be a number"),
        }
    };

    // before any look at the index: a refused client must cost nothing
    if api.clients.fetch_add(1, Ordering::Relaxed) >= MAX_CLIENTS {
        api.clients.fetch_sub(1, Ordering::Relaxed);
        return error(StatusCode::SERVICE_UNAVAILABLE, "too many clients");
    }
    let client = Client(api.clone());
    let store = api.store.clone();
    let mut stop = api.stop.subscribe();

    let (tx, rx) = mpsc::channel::<Result<Frame, Infallible>>(QUEUE);
    tokio::spawn(async move {
        let _client = client;
        // the scan of the index is work for a blocking thread
        let (scan, f) = (store.clone(), filter.clone());
        let found = tokio::task::spawn_blocking(move || match start {
            // an id that is no place in the history: the live end
            Start::After(id) => match scan.start_after(id) {
                Ok(after) => (after, None, false),
                Err(live) => (live, None, true),
            },
            Start::Since(ts) => (scan.start_since(ts), Some(ts), false),
            Start::Last(n) => (scan.start_last(&f, n), None, false),
        })
        .await;
        let Ok((mut cursor, not_before, reset)) = found else {
            return;
        };
        let mut hello =
            serde_json::json!({"status": "connected", "stream_id": name, "after": cursor});
        if reset {
            // the client knows that it did not go on where it was
            hello["reset"] = true.into();
        }
        let first = Frame::default()
            .retry(Duration::from_secs(5))
            .event("connected")
            .data(hello.to_string());
        if !send(&tx, &mut stop, first).await {
            return;
        }
        let route = route_of(&name);
        let frame = |seq: u64, json: String| {
            metrics::inc("octoflow_sse_events_sent_total", &[("route", route)]);
            Frame::default().id(seq.to_string()).data(json)
        };
        let wanted = |ts: i64, action: &str| {
            not_before.is_none_or(|t| ts >= t)
                && (actions.is_empty() || actions.iter().any(|a| a == action))
        };
        loop {
            // subscribe before the last look at the index, so that no
            // event falls between the two
            if *stop.borrow() {
                return;
            }
            let mut live = store.tx.subscribe();
            loop {
                let (scan, f) = (store.clone(), filter.clone());
                // held until the client has the chunk, see `Store::chunks`
                let _chunk = if with_payload {
                    tokio::select! {
                        slot = store.chunks.clone().acquire_owned() => slot.ok(),
                        _ = tx.closed() => return,
                        _ = stop.changed() => return,
                    }
                } else {
                    None
                };
                let Ok(share) = store.reads.clone().acquire_owned().await else {
                    return;
                };
                let read = tokio::task::spawn_blocking(move || {
                    let _share = share;
                    // without payloads a chunk is small in memory
                    let chunk = if with_payload { CHUNK } else { 8 * CHUNK };
                    let (seqs, reached) = scan.next_matches(&f, cursor, chunk);
                    scan.fetch_some(&seqs, with_payload, crate::store::CHUNK_BYTES)
                        .map(|(events, stopped)| {
                            (events, stopped.unwrap_or(reached), seqs.is_empty())
                        })
                })
                .await;
                let (events, reached, done) = match read {
                    Ok(Ok(found)) => found,
                    // the client comes back after its last id; going on
                    // would pass over the events that could not be read
                    Ok(Err(e)) => {
                        metrics::inc("octoflow_sse_replay_failures_total", &[]);
                        eprintln!("serve: replay: {e:#}");
                        let end = Frame::default()
                            .event("error")
                            .data(r#"{"error":"a stored event could not be read"}"#);
                        send(&tx, &mut stop, end).await;
                        return;
                    }
                    Err(_) => return,
                };
                for (e, f) in events {
                    // a wipe took the event between the look at the index
                    // and the read of the file
                    if crate::pack::is_wiped(&e) || !wanted(e.received_at_ms, &f.action) {
                        continue;
                    }
                    if !send(&tx, &mut stop, frame(e.seq, to_json(&e, &f, with_payload))).await {
                        return;
                    }
                }
                cursor = reached;
                if done {
                    break;
                }
            }
            loop {
                let msg = tokio::select! {
                    // a client that left must give its slot back at once
                    _ = tx.closed() => return,
                    _ = stop.changed() => return,
                    msg = live.recv() => msg,
                };
                match msg {
                    Ok(Msg::Event(l)) => {
                        if l.entry.seq <= cursor {
                            continue;
                        }
                        cursor = l.entry.seq;
                        if store.matches_live(&filter, &l) && wanted(l.entry.ts, &l.fields.action) {
                            let json = to_json(&l.event, &l.fields, with_payload);
                            if !send(&tx, &mut stop, frame(l.entry.seq, json)).await {
                                return;
                            }
                        }
                    }
                    // behind, or the index grew without a message: read it again
                    Ok(Msg::Resync) | Err(RecvError::Lagged(_)) => break,
                    Err(RecvError::Closed) => return,
                }
            }
        }
    });

    let sse = Sse::new(ReceiverStream::new(rx)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(30))
            .text("heartbeat"),
    );
    ([(header::ACCESS_CONTROL_ALLOW_ORIGIN, "*")], sse).into_response()
}

/// The route as the metrics label it: the kind, not the id.
fn route_of(name: &str) -> &'static str {
    match name.split('-').next() {
        Some("org") => "org",
        Some("repo") => "repo",
        Some("user") => "user",
        Some("pr") => "pr",
        Some("issue") => "issue",
        Some("type") => "type",
        _ => "all",
    }
}

/// A host name or an address, with or without a port.
fn is_host(host: &str) -> bool {
    let (name, port) = match host.rsplit_once(':') {
        Some((name, port)) if !port.contains(']') => (name, Some(port)),
        _ => (host, None),
    };
    let named = match name.strip_prefix('[').and_then(|n| n.strip_suffix(']')) {
        Some(v6) => v6.parse::<std::net::Ipv6Addr>().is_ok(),
        None => {
            // one dot at the end is the root of the names
            let name = name.strip_suffix('.').unwrap_or(name);
            !name.is_empty()
                && name.split('.').all(|label| {
                    !label.is_empty()
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
        }
    };
    named && port.is_none_or(|p| p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok())
}

/// The address that the client asked, as the proxy in front says it:
/// a feed names itself and the site with full addresses.
fn base_url(headers: &HeaderMap) -> String {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .filter(|h| is_host(h))
        .unwrap_or("localhost");
    let scheme = match headers.get("x-forwarded-proto").map(HeaderValue::as_bytes) {
        Some(b"https") => "https",
        _ => "http",
    };
    format!("{scheme}://{host}")
}

/// What a feed is of, for its title, from its path. `repository` is the
/// name for a path that has the id.
/// The text of a path segment, without its escapes.
fn unescaped(part: &str) -> String {
    let bytes = part.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let escaped = (bytes[i] == b'%')
            .then(|| part.get(i + 1..i + 3))
            .flatten()
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match escaped {
            Some(b) => {
                out.push(b);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn feed_label(path: &str, repository: &str) -> String {
    let parts: Vec<String> = path
        .split('/')
        .filter(|p| !p.is_empty())
        .skip(1)
        .map(unescaped)
        .collect();
    let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
    let repo = |named: &[&str]| match named {
        [owner, name] => format!("{owner}/{name}"),
        _ if !repository.is_empty() => repository.to_string(),
        _ => format!("repository {}", named.first().unwrap_or(&"")),
    };
    match parts.as_slice() {
        ["org", org] => format!("organization {org}"),
        ["user", user] => format!("user {user}"),
        ["repo", named @ ..] => repo(named),
        ["pr", named @ .., number] => format!("{} pull request #{number}", repo(named)),
        ["issue", named @ .., number] => format!("{} issue #{number}", repo(named)),
        ["type", event] => format!("type {event}"),
        _ => "all events".into(),
    }
}

/// The newest items of a route, the newest first. `None` when `stop`
/// said to stop.
///
/// It reads the events in small groups from the newest back, and ends
/// when it has `n` items, or after FEED_SCAN events, or after the group
/// that takes the payloads that it read past FEED_BYTES.
fn feed_items(
    store: &Store,
    filter: &Filter,
    actions: &[String],
    n: usize,
    with_repo: bool,
    stop: &dyn Fn() -> bool,
) -> Result<Option<Vec<feed::Item>>> {
    let mut items = Vec::new();
    let (mut before, mut scanned, mut bytes, mut kept) = (u64::MAX, 0, 0, 0);
    while items.len() < n && scanned < FEED_SCAN && bytes < FEED_BYTES {
        // the index does not know the action: with one, read on until
        // enough events match
        let want = if actions.is_empty() {
            n - items.len()
        } else {
            FEED_GROUP
        };
        let group = want.min(FEED_GROUP).min(FEED_SCAN - scanned);
        let Some(mut seqs) = store.prev_matches(filter, before, group, stop) else {
            return Ok(None);
        };
        let Some(&oldest) = seqs.last() else {
            break;
        };
        before = oldest;
        scanned += seqs.len();
        // a read wants them to rise
        seqs.reverse();
        let mut found = Vec::new();
        let mut rest = &seqs[..];
        while !rest.is_empty() {
            if stop() {
                return Ok(None);
            }
            let (rows, stopped) = store.fetch_some(rest, true, crate::store::CHUNK_BYTES)?;
            for (e, f) in rows {
                let size = e.payload.len();
                bytes += size;
                if crate::pack::is_wiped(&e) {
                    continue;
                }
                let item = feed::item(&e, &f, with_repo);
                let wanted = actions.is_empty()
                    || actions.iter().any(|a| match a.as_str() {
                        "merged" => item.merged,
                        action => action == item.action,
                    });
                if wanted {
                    found.push((item, size));
                }
            }
            match stopped {
                Some(seq) => rest = &rest[rest.partition_point(|s| *s <= seq)..],
                None => break,
            }
        }
        found.reverse();
        for (item, size) in found {
            // the newest entries whose events fit in the limit, and the
            // first one in any case
            if kept + size > FEED_BYTES && !items.is_empty() {
                bytes = FEED_BYTES;
                break;
            }
            kept += size;
            items.push(item);
        }
    }
    items.truncate(n);
    Ok(Some(items))
}

/// `etag` is the quoted tag. It goes out as a weak one: the proxy in
/// front compresses the document, which makes a strong tag weak, and the
/// 304 that the proxy gives from its copy must name the same tag.
fn feed_answer(status: StatusCode, etag: &str, body: String) -> Response {
    let mut response = (
        status,
        [
            (header::CONTENT_TYPE, "application/atom+xml; charset=utf-8"),
            // A cache in front keeps the document for a minute. A reader
            // asks each time: a copy that it kept for its own minute
            // would be up to two minutes old, and a cache does not say
            // how old its copy is. The question costs a 304.
            (header::CACHE_CONTROL, FEED_CACHE),
        ],
        body,
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&format!("W/{etag}")) {
        response.headers_mut().insert(header::ETAG, value);
    }
    response
}

/// The quoted tags of one If-None-Match line, without the mark of a weak
/// one. Empty for a line that is no list of tags. A list may have empty
/// members.
fn tags(line: &str) -> Vec<&str> {
    let blank = [' ', '\t'];
    let mut out = Vec::new();
    let mut rest = line;
    loop {
        rest = rest.trim_start_matches([',', ' ', '\t']);
        if rest.is_empty() {
            return out;
        }
        let quoted = rest.strip_prefix("W/").unwrap_or(rest);
        let Some(len) = quoted.strip_prefix('"').and_then(|opaque| opaque.find('"')) else {
            return Vec::new();
        };
        out.push(&quoted[..len + 2]);
        rest = quoted[len + 2..].trim_start_matches(blank);
        if !rest.is_empty() && !rest.starts_with(',') {
            return Vec::new();
        }
    }
}

/// Whether the client has the document of this quoted tag: If-None-Match
/// on one or more lines, each a list of tags or `*`. A weak tag is the
/// same document.
fn has_document(headers: &HeaderMap, etag: &str) -> bool {
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        // a tag may have bytes that are no ASCII: they match no tag here
        .map(|line| String::from_utf8_lossy(line.as_bytes()))
        .any(|line| line.trim() == "*" || tags(&line).contains(&etag))
}

/// The numbers in the path of a feed without zeros in front: the id of
/// an organization, a repository or a user, and the number of a pull
/// request or an issue. In `/feed/repo/{owner}/{name}` no part is a
/// number, also when it has only digits.
fn plain_numbers(path: &str) -> String {
    let mut parts: Vec<&str> = path.split('/').collect();
    fn number(part: &str) -> Option<&str> {
        // as the routes read an id: what is too long for one is a name
        let digits = !part.is_empty()
            && part.bytes().all(|b| b.is_ascii_digit())
            && part.parse::<u64>().is_ok();
        digits.then(|| match part.trim_start_matches('0') {
            "" => "0",
            short => short,
        })
    }
    let numbers: &[usize] = match parts.as_slice() {
        ["", "feed", "org" | "repo" | "user", _] => &[3],
        ["", "feed", "pr" | "issue", _, _] => &[3, 4],
        ["", "feed", "pr" | "issue", _, _, _] => &[5],
        _ => &[],
    };
    for at in numbers {
        if let Some(short) = number(parts[*at]) {
            parts[*at] = short;
        }
    }
    parts.join("/")
}

/// A path in one form: an escape of a character that needs none is that
/// character, and the other escapes are in upper case.
fn plain_path(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = String::with_capacity(path.len());
    let mut i = 0;
    while i < bytes.len() {
        let escaped = (bytes[i] == b'%')
            .then(|| path.get(i + 1..i + 3))
            .flatten()
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match escaped {
            Some(b) if b.is_ascii_alphanumeric() || b"._~-".contains(&b) => {
                out.push(b as char);
                i += 3;
            }
            Some(b) => {
                out.push_str(&format!("%{b:02X}"));
                i += 3;
            }
            None if bytes[i].is_ascii_alphanumeric() || b"._~-/".contains(&bytes[i]) => {
                out.push(bytes[i] as char);
                i += 1;
            }
            // a character that may stand as it is or as an escape: the
            // escape
            None => {
                out.push_str(&format!("%{:02X}", bytes[i]));
                i += 1;
            }
        }
    }
    out
}

/// A value of the query in the address that a feed gives as its own.
fn query_value(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"._~-,/".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The turn of a blocking task: its share of the feed work, until the
/// task takes it at its start.
type Turn = Arc<Mutex<Option<tokio::sync::OwnedSemaphorePermit>>>;

/// A blocking task of one request. When the request ends without it, a
/// task that still waits for a thread does not start, and its turn is
/// free at once: the pool would keep the turn until a thread comes to
/// the task, for a request that has its answer. A task that runs has
/// taken the turn and keeps it to its end.
struct Task<T>(tokio::task::JoinHandle<Option<T>>, Turn);

impl<T: Send + 'static> Task<T> {
    /// The task gives `None` when it did not do its work.
    fn start(
        permit: tokio::sync::OwnedSemaphorePermit,
        work: impl FnOnce() -> Option<T> + Send + 'static,
    ) -> Self {
        let turn: Turn = Arc::new(Mutex::new(Some(permit)));
        let taken = turn.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let _permit = taken.lock().unwrap().take()?;
            work()
        });
        Task(handle, turn)
    }
}

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.0.abort();
        self.1.lock().unwrap().take();
    }
}

struct Left(Arc<AtomicBool>);

impl Drop for Left {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// The route as an Atom feed: its newest events as one document.
///
/// A reader of feeds asks again and again, mostly for a document that
/// did not change. The ETag is a hash of the document, so it is the same
/// from each reader of a site and changes with all that is in it. To
/// answer without the document, the server keeps the ETag that it gave
/// for an address with what the index said then: when the index says
/// the same now, the document is the same.
async fn feed_of(
    api: Arc<Api>,
    name: String,
    filter: Filter,
    params: Params,
    head: Head,
) -> Response {
    let route = route_of(&name);
    let count = |result: &str| {
        metrics::inc(
            "octoflow_feed_requests_total",
            &[("route", route), ("result", result)],
        )
    };
    // an address that the server does not know is a new entry in a cache
    // in front, and a new document to build
    let known = ["last", "type", "action", "ref"];
    let query = head.uri.query().unwrap_or("");
    if query.len() > FEED_QUERY
        || query
            .split('&')
            .filter(|pair| !pair.is_empty())
            .any(|pair| !known.contains(&pair.split('=').next().unwrap_or("")))
    {
        return error(
            StatusCode::BAD_REQUEST,
            "a feed takes last, type, action and ref",
        );
    }
    let n = match params.last.as_deref().map(str::parse::<usize>) {
        None => FEED_ITEMS,
        Some(Ok(n)) => n.min(FEED_ITEMS_MAX),
        Some(Err(_)) => return error(StatusCode::BAD_REQUEST, "last must be a number"),
    };
    let (mut filter, mut actions) = match narrowed(filter, &params) {
        Ok(found) => found,
        Err(refused) => return *refused,
    };
    if actions
        .iter()
        .any(|a| !a.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
    {
        return error(StatusCode::BAD_REQUEST, "action must be a list of actions");
    }
    // each list in one form: a value once, and in order
    let mut types = list(&params.types);
    for values in [
        &mut types,
        &mut actions,
        &mut filter.refs,
        &mut filter.types,
    ] {
        values.sort();
        values.dedup();
    }

    // One address for one feed, whatever the order and the escapes of
    // the request: a request in another form is sent to it. A cache in
    // front keeps one document for each address that answers.
    let mut chosen = Vec::new();
    if n != FEED_ITEMS {
        chosen.push(format!("last={n}"));
    }
    for (key, values) in [
        ("type", types.clone()),
        ("action", actions.clone()),
        ("ref", filter.refs.clone()),
    ] {
        if !values.is_empty() {
            chosen.push(format!("{key}={}", query_value(&values.join(","))));
        }
    }
    let mut address = plain_numbers(&plain_path(head.uri.path()));
    if !chosen.is_empty() {
        address.push_str(&format!("?{}", chosen.join("&")));
    }
    let asked = head.uri.path_and_query().map_or("", |p| p.as_str());
    if asked != address {
        return match HeaderValue::from_str(&address) {
            Ok(to) => (StatusCode::PERMANENT_REDIRECT, [(header::LOCATION, to)]).into_response(),
            Err(_) => error(StatusCode::BAD_REQUEST, "not an address of a feed"),
        };
    }
    let base = base_url(&head.headers);
    let self_url = format!("{base}{address}");

    // only a pull request is merged: without this, the events of every
    // other type are read and use up what one feed may read
    if !actions.is_empty() && actions.iter().all(|a| a == "merged") {
        if filter.types.is_empty() {
            filter.types.push("pull_request".into());
        } else {
            filter.types.retain(|t| t == "pull_request");
            if filter.types.is_empty() {
                filter.types.push(String::new());
            }
        }
    }
    if filter.types.is_empty() {
        filter.not_types = feed::MACHINE_TYPES.map(str::to_string).to_vec();
    }

    let busy = || {
        let mut refused = error(StatusCode::SERVICE_UNAVAILABLE, "the feed is not available");
        refused
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
        refused
    };
    // the document of some items, and its ETag: a hash of it
    let with_repo = filter.repo.is_none();
    let narrowing = [types, actions.clone(), filter.refs.clone()].concat();
    let document = |items: &[feed::Item]| {
        let repository = match (with_repo, items.first()) {
            (false, Some(item)) => item.repository.as_str(),
            _ => "",
        };
        let mut title = format!("{}: {}", api.title, feed_label(head.uri.path(), repository));
        if !narrowing.is_empty() {
            title.push_str(&format!(" ({})", narrowing.join(", ")));
        }
        let document = feed::atom(
            &feed::Meta {
                title: &title,
                self_url: &self_url,
                site_url: &format!("{base}/"),
            },
            items,
        );
        let etag = format!(
            "\"{}\"",
            hex::encode(&Sha256::digest(document.as_bytes())[..16])
        );
        (document, etag)
    };
    let answer = |document: String, etag: String| {
        if has_document(&head.headers, &etag) {
            count("unchanged");
            return feed_answer(StatusCode::NOT_MODIFIED, &etag, String::new());
        }
        count("built");
        feed_answer(StatusCode::OK, &etag, document)
    };
    // a feed of no entries is the same document whatever the index has
    if n == 0 {
        let (document, etag) = document(&[]);
        return answer(document, etag);
    }

    // The work for one request ends when its client is gone, and after
    // FEED_TIME in any case: a proxy in front can keep its request open
    // after its own client left. A read that does not come back in that
    // time is left to end by itself, and the request is answered.
    let left = Arc::new(AtomicBool::new(false));
    let _left = Left(left.clone());
    let until = Instant::now() + FEED_TIME;
    let stop = move || left.load(Ordering::Relaxed) || Instant::now() >= until;
    let late = stop.clone();
    let rest = || until.saturating_duration_since(Instant::now());

    // One look at the index. It has its own bound: a look for what few
    // events have goes through the whole index, and the blocking threads
    // are also those of the streams.
    let waited =
        tokio::time::timeout(FEED_WAIT.min(rest()), api.checks.clone().acquire_owned()).await;
    let Ok(Ok(share)) = waited else {
        count("busy");
        return busy();
    };
    let (store, f, stopped) = (api.store.clone(), filter.clone(), stop.clone());
    // the route with its ids: a name can come to mean another account
    let of = name.clone();
    let mut looked = Task::start(share, move || {
        // it waited for a thread, and its request is gone or too old
        if stopped() {
            return None;
        }
        // the count first: a change after it makes the state too old,
        // never too new
        let generation = store.generation();
        let with_comments = store.is_pull_request(&f);
        let newest = store.prev_matches(&f, u64::MAX, 1, &stopped)?;
        // Is the index what the files are? After a wipe it is not, for
        // a moment: then nothing that was kept is trusted, and the
        // document is built from the files. Asked after the look, and
        // with the count once more: a wipe during the look is seen.
        let settled = store.settled() && store.generation() == generation;
        Some((
            (generation, newest.first().copied(), with_comments, of),
            settled,
        ))
    });
    let Ok(Ok(Some((state, settled)))) = tokio::time::timeout(rest(), &mut looked.0).await else {
        count("busy");
        return busy();
    };
    if late() {
        count("busy");
        return busy();
    }
    let kept = api
        .etags
        .lock()
        .unwrap()
        .get(&self_url)
        .filter(|kept| settled && kept.0 == state)
        .map(|kept| kept.1.clone());
    if let Some(etag) = kept.filter(|etag| has_document(&head.headers, etag)) {
        count("not_modified");
        return feed_answer(StatusCode::NOT_MODIFIED, &etag, String::new());
    }

    let waited =
        tokio::time::timeout(FEED_WAIT.min(rest()), api.feeds.clone().acquire_owned()).await;
    let Ok(Ok(permit)) = waited else {
        count("busy");
        return busy();
    };
    api.builds.fetch_add(1, Ordering::Relaxed);
    let (store, f, wanted) = (api.store.clone(), filter.clone(), actions);
    let mut read = Task::start(permit, move || {
        if stop() {
            return None;
        }
        Some(feed_items(&store, &f, &wanted, n, with_repo, &stop))
    });
    let items = match tokio::time::timeout(rest(), &mut read.0).await {
        Ok(Ok(Some(Ok(Some(items))))) if !late() => items,
        Ok(Ok(Some(Err(e)))) if !late() => {
            count("error");
            eprintln!("serve: feed: {e:#}");
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "a stored event could not be read",
            );
        }
        // stopped, or not back in the time
        _ => {
            count("busy");
            return busy();
        }
    };
    let (document, etag) = document(&items);
    if late() {
        count("busy");
        return busy();
    }
    {
        let mut etags = api.etags.lock().unwrap();
        if etags.len() >= FEED_ETAGS && !etags.contains_key(&self_url) {
            // any one: the server builds its document again when asked
            if let Some(one) = etags.keys().next().cloned() {
                etags.remove(&one);
            }
        }
        etags.insert(self_url.clone(), (state, etag.clone()));
    }
    answer(document, etag)
}

async fn feeds_opml(State(api): State<Arc<Api>>, head: Head) -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/x-opml; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=3600"),
        ],
        feed::opml(&api.title, &base_url(&head.headers), &api.streams),
    )
        .into_response()
}

type Ctx = (State<Arc<Api>>, Query<Params>, Head);

fn unknown(what: &str) -> Response {
    error(
        StatusCode::NOT_FOUND,
        &format!(
            "octoflow has no event of this {what}; it only knows the names it has seen in an event"
        ),
    )
}

async fn all((State(api), Query(p), h): Ctx) -> Response {
    stream(api, "events".into(), Filter::default(), p, h).await
}

async fn org(Path(x): Path<String>, (State(api), Query(p), h): Ctx) -> Response {
    let Some(id) = digits(&x).or_else(|| api.store.org_id(&x)) else {
        return unknown("organization");
    };
    stream(
        api,
        format!("org-{id}"),
        Filter {
            org: Some(id),
            ..Default::default()
        },
        p,
        h,
    )
    .await
}

async fn user(Path(x): Path<String>, (State(api), Query(p), h): Ctx) -> Response {
    let Some(id) = digits(&x).or_else(|| api.store.user_id(&x)) else {
        return unknown("user");
    };
    stream(
        api,
        format!("user-{id}"),
        Filter {
            user: Some(id),
            ..Default::default()
        },
        p,
        h,
    )
    .await
}

async fn repo_id(Path(x): Path<String>, (State(api), Query(p), h): Ctx) -> Response {
    let Some(id) = digits(&x) else {
        return error(StatusCode::NOT_FOUND, "not found");
    };
    stream(
        api,
        format!("repo-{id}"),
        Filter {
            repo: Some(id),
            ..Default::default()
        },
        p,
        h,
    )
    .await
}

async fn repo_name(
    Path((owner, name)): Path<(String, String)>,
    (State(api), Query(p), h): Ctx,
) -> Response {
    let Some(id) = api.store.repo_id(&format!("{owner}/{name}")) else {
        return unknown("repository");
    };
    stream(
        api,
        format!("repo-{id}"),
        Filter {
            repo: Some(id),
            ..Default::default()
        },
        p,
        h,
    )
    .await
}

async fn thread(
    api: Arc<Api>,
    kind: Thread,
    repo: Option<u64>,
    number: &str,
    p: Params,
    h: Head,
) -> Response {
    let Some(repo) = repo else {
        return unknown("repository");
    };
    let Some(number) = digits(number).and_then(|n| u32::try_from(n).ok()) else {
        return error(StatusCode::NOT_FOUND, "not found");
    };
    let name = format!(
        "{}-{repo}-{number}",
        if kind == Thread::Pr { "pr" } else { "issue" }
    );
    stream(
        api,
        name,
        Filter {
            repo: Some(repo),
            thread: Some((kind, number)),
            ..Default::default()
        },
        p,
        h,
    )
    .await
}

async fn pr_id(Path((r, n)): Path<(String, String)>, (State(api), Query(p), h): Ctx) -> Response {
    let Some(repo) = digits(&r) else {
        return error(StatusCode::NOT_FOUND, "not found");
    };
    thread(api, Thread::Pr, Some(repo), &n, p, h).await
}

async fn pr_name(
    Path((o, r, n)): Path<(String, String, String)>,
    (State(api), Query(p), h): Ctx,
) -> Response {
    let repo = api.store.repo_id(&format!("{o}/{r}"));
    thread(api, Thread::Pr, repo, &n, p, h).await
}

async fn issue_id(
    Path((r, n)): Path<(String, String)>,
    (State(api), Query(p), h): Ctx,
) -> Response {
    let Some(repo) = digits(&r) else {
        return error(StatusCode::NOT_FOUND, "not found");
    };
    thread(api, Thread::Issue, Some(repo), &n, p, h).await
}

async fn issue_name(
    Path((o, r, n)): Path<(String, String, String)>,
    (State(api), Query(p), h): Ctx,
) -> Response {
    let repo = api.store.repo_id(&format!("{o}/{r}"));
    thread(api, Thread::Issue, repo, &n, p, h).await
}

async fn by_type(Path(t): Path<String>, (State(api), Query(p), h): Ctx) -> Response {
    if t.is_empty() || !t.bytes().all(|b| b.is_ascii_lowercase() || b == b'_') {
        return error(StatusCode::NOT_FOUND, "not found");
    }
    stream(
        api,
        format!("type-{t}"),
        Filter {
            types: vec![t],
            ..Default::default()
        },
        p,
        h,
    )
    .await
}

async fn stats(State(api): State<Arc<Api>>) -> Response {
    let s = api.store.stats();
    let mut body = serde_json::json!({
        "total_clients": api.clients.load(Ordering::Relaxed),
        "events_stored": s.events,
        "last_sequence": s.head,
    });
    if let Some(ts) = s.first_ts {
        body["stored_since"] = rfc3339(ts).into();
    }
    json(StatusCode::OK, body.to_string())
}

/// The refused deliveries of each of `n` minutes from `start_ms`, from
/// the file that the receiver appends to.
fn refused_per_minute(data: &std::path::Path, start_ms: i64, n: usize) -> Vec<i64> {
    let mut out = vec![0; n];
    let text = std::fs::read_to_string(crate::ingest::refused_log(data)).unwrap_or_default();
    for line in text.lines() {
        let ts: Option<i64> = line.split(' ').next().and_then(|t| t.parse().ok());
        if let Some(slot) = ts
            .filter(|t| *t >= start_ms)
            .and_then(|t| out.get_mut(((t - start_ms) / 60_000) as usize))
        {
            *slot += 1;
        }
    }
    out
}

fn status_body(api: &Api, now_ms: i64) -> String {
    const MINUTES: usize = 1440;
    let start = (now_ms / 60_000 - (MINUTES as i64 - 1)) * 60_000;
    let events = api.store.per_minute(start, MINUTES);
    let refused = refused_per_minute(&api.data, start, MINUTES);
    let sum = |v: &[i64], last: usize| v[v.len() - last..].iter().sum::<i64>();
    let mut body = serde_json::json!({
        "now": rfc3339(now_ms),
        "start": rfc3339(start),
        "step": 60,
        "events_1h": sum(&events, 60),
        "events_24h": sum(&events, MINUTES),
        "refused_1h": sum(&refused, 60),
        "refused_24h": sum(&refused, MINUTES),
        "events": events,
        "refused": refused,
    });
    if let Some(ts) = api.store.stats().last_ts {
        body["last_event"] = rfc3339(ts).into();
    }
    body.to_string()
}

async fn status(State(api): State<Arc<Api>>) -> Response {
    if let Some((at, body)) = api.status.lock().unwrap().as_ref() {
        if at.elapsed() < Duration::from_secs(10) {
            return json(StatusCode::OK, body.clone());
        }
    }
    let scan = api.clone();
    let now = chrono::Utc::now().timestamp_millis();
    let Ok(body) = tokio::task::spawn_blocking(move || status_body(&scan, now)).await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "status not available");
    };
    *api.status.lock().unwrap() = Some((Instant::now(), body.clone()));
    json(StatusCode::OK, body)
}

/// SITE_STREAMS as "label=/events/repo/1,other=/events/org/2".
fn site_streams(streams: &str) -> Result<Vec<(String, String)>> {
    let mut list = Vec::new();
    for item in streams.split(',').map(str::trim).filter(|i| !i.is_empty()) {
        let (label, path) = item
            .split_once('=')
            .map(|(l, p)| (l.trim(), p.trim()))
            .filter(|(l, p)| !l.is_empty() && p.starts_with("/events"))
            .ok_or_else(|| anyhow::anyhow!("SITE_STREAMS: want label=/events/..., got {item:?}"))?;
        list.push((label.to_string(), path.to_string()));
    }
    Ok(list)
}

/// The settings of the landing page: SITE_TITLE, SITE_INTRO, and
/// SITE_STREAMS.
fn site_body(title: &str, intro: &str, streams: &[(String, String)]) -> String {
    let list: Vec<_> = streams
        .iter()
        .map(|(label, path)| serde_json::json!({"label": label, "path": path}))
        .collect();
    // feeds: this server has /feed and /feeds.opml, and the page shows them
    let mut body = serde_json::json!({"title": title, "streams": list, "feeds": true});
    if !intro.is_empty() {
        body["intro"] = intro.into();
    }
    body.to_string()
}

/// Tells systemd that the unit is ready: the index is loaded and the port
/// is open. Until then a deploy does not stop the other reader. Without
/// systemd there is no socket to tell, and nothing happens.
fn ready() {
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr, UnixDatagram};
    let Ok(path) = std::env::var("NOTIFY_SOCKET") else {
        return;
    };
    let sent = UnixDatagram::unbound().and_then(|socket| match path.strip_prefix('@') {
        // a name in the abstract namespace, not a file
        Some(name) => socket.send_to_addr(b"READY=1", &SocketAddr::from_abstract_name(name)?),
        None => socket.send_to(b"READY=1", &path),
    });
    if let Err(e) = sent {
        eprintln!("serve: cannot tell systemd that the unit is ready: {e}");
    }
}

fn api_of(
    data: &std::path::Path,
    user_skip: Vec<String>,
    title: String,
    intro: &str,
    streams: Vec<(String, String)>,
) -> Result<Arc<Api>> {
    Ok(Arc::new(Api {
        store: Store::open(data, user_skip)?,
        data: data.to_path_buf(),
        clients: AtomicUsize::new(0),
        site: site_body(&title, intro, &streams),
        title,
        streams,
        feeds: Arc::new(tokio::sync::Semaphore::new(FEED_BUILDS)),
        builds: AtomicUsize::new(0),
        checks: Arc::new(tokio::sync::Semaphore::new(FEED_CHECKS)),
        etags: Mutex::new(HashMap::new()),
        status: Mutex::new(None),
        stop: tokio::sync::watch::channel(false).0,
    }))
}

fn routes(api: Arc<Api>) -> Router {
    Router::new()
        .route("/events", get(all))
        .route("/events/org/{org}", get(org))
        .route("/events/user/{user}", get(user))
        .route("/events/repo/{repo}", get(repo_id))
        .route("/events/repo/{owner}/{name}", get(repo_name))
        .route("/events/pr/{repo}/{number}", get(pr_id))
        .route("/events/pr/{owner}/{name}/{number}", get(pr_name))
        .route("/events/issue/{repo}/{number}", get(issue_id))
        .route("/events/issue/{owner}/{name}/{number}", get(issue_name))
        .route("/events/type/{event_type}", get(by_type))
        .route("/feed", get(all))
        .route("/feed/org/{org}", get(org))
        .route("/feed/user/{user}", get(user))
        .route("/feed/repo/{repo}", get(repo_id))
        .route("/feed/repo/{owner}/{name}", get(repo_name))
        .route("/feed/pr/{repo}/{number}", get(pr_id))
        .route("/feed/pr/{owner}/{name}/{number}", get(pr_name))
        .route("/feed/issue/{repo}/{number}", get(issue_id))
        .route("/feed/issue/{owner}/{name}/{number}", get(issue_name))
        .route("/feed/type/{event_type}", get(by_type))
        .route("/feeds.opml", get(feeds_opml))
        .route("/stats", get(stats))
        .route("/status", get(status))
        .route(
            "/site",
            get(
                |State(api): State<Arc<Api>>| async move { json(StatusCode::OK, api.site.clone()) },
            ),
        )
        .route(
            "/health",
            get(|| async { json(StatusCode::OK, r#"{"status":"healthy"}"#.into()) }),
        )
        .layer(axum::middleware::from_fn(cors))
        .with_state(api)
}

pub async fn run(data: &std::path::Path, listen: &str, metrics_listen: String) -> Result<()> {
    let env = |name: &str| std::env::var(name).unwrap_or_default();
    // the name that this setting had in the Go services before: the
    // deployments have it
    let user_skip: Vec<String> = env("DISPATCH_USER_SKIP_EVENTS")
        .split(',')
        .filter(|t| !t.is_empty())
        .map(str::to_string)
        .collect();
    let title = Some(env("SITE_TITLE"))
        .filter(|t| !t.is_empty())
        .unwrap_or("Octoflow".into());
    let api = api_of(
        data,
        user_skip,
        title,
        &env("SITE_INTRO"),
        site_streams(&env("SITE_STREAMS"))?,
    )?;
    let api_stop = api.stop.clone();
    let gauges = api.clone();
    metrics::collect(move || {
        let s = gauges.store.stats();
        let clients = gauges.clients.load(Ordering::Relaxed);
        metrics::set("octoflow_sse_clients", &[], clients as f64);
        metrics::set("octoflow_stream_messages", &[], s.events as f64);
        metrics::set("octoflow_store_files", &[], s.files as f64);
        metrics::set("octoflow_store_segments", &[], s.segments as f64);
        for (name, ts) in [
            ("octoflow_stream_first_event_timestamp_seconds", s.first_ts),
            ("octoflow_stream_last_event_timestamp_seconds", s.last_ts),
        ] {
            if let Some(ts) = ts {
                metrics::set(name, &[], ts as f64 / 1000.0);
            }
        }
    });
    metrics::serve(metrics_listen).await?;
    let app = routes(api);
    let stopper = api_stop;
    let listener = listener(listen)?;
    eprintln!("serve: listening on {}", listener.local_addr()?);
    ready();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown().await;
            // an SSE stream never ends by itself: end them, or the stop
            // waits for every client. A client comes back with its last id.
            let _ = stopper.send(true);
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn since_takes_a_time_or_a_duration() {
        let now = 1_796_000_000_000;
        assert_eq!(since_ms("90m", now), Some(now - 90 * 60 * 1000));
        assert_eq!(since_ms("2d", now), Some(now - 2 * 86400 * 1000));
        assert_eq!(
            since_ms("2026-11-22T08:00:00Z", now),
            Some(1_795_334_400_000)
        );
        for bad in ["soon", "", "m", "-5m", "1é", "é"] {
            assert_eq!(since_ms(bad, now), None, "{bad}");
        }
    }

    #[test]
    fn site_settings_become_the_json_of_the_landing_page() {
        let streams = site_streams("numtide/x=/events/repo/111").unwrap();
        let body = site_body("Octoflow", "", &streams);
        assert_eq!(
            body,
            r#"{"feeds":true,"streams":[{"label":"numtide/x","path":"/events/repo/111"}],"title":"Octoflow"}"#
        );
        assert!(site_body("t", "hello", &[]).contains(r#""intro":"hello""#));
        for bad in ["nolabel", "=/events", "x=/feed"] {
            assert!(site_streams(bad).is_err(), "{bad}");
        }
        assert_eq!(site_streams("all=/events").unwrap().len(), 1);
    }

    fn event(n: u64, kind: &str, payload: &str) -> crate::event::Event {
        crate::event::Event {
            seq: 0,
            received_at_ms: 1_796_000_000_000 + n as i64 * 1000,
            id: format!("00000000-0000-0000-0000-{n:012}"),
            event: kind.into(),
            hook_id: "1".into(),
            hook_installation: String::new(),
            payload: format!(
                r#"{{{payload},"repository":{{"id":10,"full_name":"o/r","html_url":"https://github.com/o/r"}},"organization":{{"login":"o","id":5}}}}"#
            )
            .into_bytes(),
        }
    }

    const PR7: &str = r#""pull_request":{"number":7,"title":"fix <it> & more","head":{"sha":"abc"},
        "html_url":"https://github.com/o/r/pull/7","user":{"id":2},"merged":MERGED},
        "sender":{"login":"alice","id":2}"#;

    /// Seven events: of a pull request with a CI event, a comment and a
    /// merge, of a second pull request, of an issue, and a push.
    fn history() -> Vec<crate::event::Event> {
        let pr7 = |merged: &str| PR7.replace("MERGED", merged);
        vec![
            event(
                1,
                "pull_request",
                &format!(r#""action":"opened",{}"#, pr7("false")),
            ),
            event(
                2,
                "check_run",
                r#""action":"completed","check_run":{"name":"eval","head_sha":"abc","conclusion":"success"}"#,
            ),
            event(
                3,
                "issue_comment",
                r#""action":"created","issue":{"number":7,"title":"fix <it> & more","pull_request":{}},
                    "comment":{"body":"looks good","html_url":"https://github.com/o/r/pull/7#c1"},
                    "sender":{"login":"bob","id":3}"#,
            ),
            event(
                4,
                "pull_request",
                &format!(r#""action":"closed",{}"#, pr7("true")),
            ),
            event(
                5,
                "pull_request",
                r#""action":"closed","pull_request":{"number":8,"title":"not wanted","merged":false,
                    "head":{"sha":"def"}},"sender":{"login":"bob","id":3}"#,
            ),
            event(
                6,
                "issues",
                r#""action":"opened","issue":{"number":9,"title":"a bug"},"sender":{"login":"carol","id":4}"#,
            ),
            event(
                7,
                "push",
                r#""ref":"refs/heads/master","commits":[{"message":"one"}],
                    "head_commit":{"message":"one"},"sender":{"login":"alice","id":2}"#,
            ),
        ]
    }

    struct Served {
        addr: std::net::SocketAddr,
        api: Arc<Api>,
        writer: crate::wal::Writer,
        _dir: tempfile::TempDir,
    }

    fn served() -> Served {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = crate::wal::Writer::open(dir.path()).unwrap();
        for e in history() {
            writer.append(e).unwrap();
        }
        let streams = site_streams("o/r=/events/repo/10").unwrap();
        let api = api_of(dir.path(), Vec::new(), "Octoflow".into(), "", streams).unwrap();
        wait_for(&api, 7);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let app = routes(api.clone());
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                axum::serve(listener, app).await.unwrap();
            });
        });
        Served {
            addr,
            api,
            writer,
            _dir: dir,
        }
    }

    fn wait_for(api: &Api, head: u64) {
        let until = Instant::now() + Duration::from_secs(10);
        while api.store.head() < head {
            assert!(Instant::now() < until, "the reader did not reach {head}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    struct Answer {
        status: u16,
        /// lower case
        head: String,
        body: String,
    }

    impl Answer {
        fn header(&self, name: &str) -> Option<&str> {
            self.head
                .lines()
                .find_map(|line| line.strip_prefix(&format!("{name}: ")))
        }

        /// as the server sent it: `head` is in lower case
        fn etag(&self) -> String {
            self.header("etag").unwrap().replacen("w/", "W/", 1)
        }

        fn titles(&self) -> Vec<&str> {
            self.body
                .split("<entry>")
                .skip(1)
                .map(|entry| {
                    let from = entry.find("<title>").unwrap() + "<title>".len();
                    &entry[from..entry.find("</title>").unwrap()]
                })
                .collect()
        }
    }

    fn ask(s: &Served, method: &str, path: &str, headers: &[(&str, &str)]) -> Answer {
        use std::io::{Read, Write};
        let mut request =
            format!("{method} {path} HTTP/1.1\r\nHost: feeds.test\r\nConnection: close\r\n");
        for (name, value) in headers {
            request.push_str(&format!("{name}: {value}\r\n"));
        }
        request.push_str("\r\n");
        let mut stream = std::net::TcpStream::connect(s.addr).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        let (head, body) = answer.split_once("\r\n\r\n").unwrap();
        Answer {
            status: head.split(' ').nth(1).unwrap().parse().unwrap(),
            head: head.to_lowercase(),
            body: body.to_string(),
        }
    }

    #[test]
    fn a_feed_is_the_newest_events_of_its_route_without_ci() {
        let s = served();
        let all = ask(&s, "GET", "/feed", &[]);
        assert_eq!(all.status, 200);
        assert_eq!(
            all.header("content-type"),
            Some("application/atom+xml; charset=utf-8")
        );
        assert_eq!(all.header("cache-control"), Some(FEED_CACHE));
        assert_eq!(
            all.titles(),
            [
                "o/r: alice pushed 1 commit to master: one",
                "o/r: Issue #9 opened by carol: a bug",
                "o/r: PR #8 closed by bob: not wanted",
                "o/r: PR #7 merged by alice: fix &lt;it&gt; &amp; more",
                "o/r: bob commented on PR #7: fix &lt;it&gt; &amp; more",
                "o/r: PR #7 opened by alice: fix &lt;it&gt; &amp; more",
            ]
        );
        assert!(all.body.contains("<title>Octoflow: all events</title>"));
        assert!(all.body.contains("<id>http://feeds.test/feed</id>"));
        assert!(all
            .body
            .contains("<id>urn:uuid:00000000-0000-0000-0000-000000000007</id>"));
        assert!(all.body.contains("<summary>looks good</summary>"));

        // the type parameter asks for the CI events
        let ci = ask(&s, "GET", "/feed?type=check_run", &[]);
        assert_eq!(ci.titles(), ["o/r: Check eval success"]);
        assert!(ci
            .body
            .contains("<title>Octoflow: all events (check_run)</title>"));

        let two = ask(&s, "GET", "/feed/repo/o/r?last=2", &[]);
        assert_eq!(
            two.titles(),
            [
                "alice pushed 1 commit to master: one",
                "Issue #9 opened by carol: a bug"
            ]
        );
        assert!(two.body.contains("<title>Octoflow: o/r</title>"));
        assert!(two
            .body
            .contains("href=\"http://feeds.test/feed/repo/o/r?last=2\""));
        // the path with the id gets the name from the events
        let by_id = ask(&s, "GET", "/feed/repo/10?last=1", &[]);
        assert!(by_id.body.contains("<title>Octoflow: o/r</title>"));
        assert_eq!(ask(&s, "GET", "/feed?last=0", &[]).titles().len(), 0);

        let https = ask(&s, "GET", "/feed", &[("X-Forwarded-Proto", "https")]);
        assert!(https.body.contains("<id>https://feeds.test/feed</id>"));
    }

    #[test]
    fn a_feed_of_a_pull_request_has_its_comments() {
        let s = served();
        let pr = ask(&s, "GET", "/feed/pr/o/r/7", &[]);
        assert_eq!(
            pr.titles(),
            [
                "PR #7 merged by alice: fix &lt;it&gt; &amp; more",
                "bob commented on PR #7: fix &lt;it&gt; &amp; more",
                "PR #7 opened by alice: fix &lt;it&gt; &amp; more",
            ]
        );
        assert!(pr
            .body
            .contains("<title>Octoflow: o/r pull request #7</title>"));
        let ci = ask(&s, "GET", "/feed/pr/10/7?type=check_run", &[]);
        assert_eq!(ci.titles(), ["Check eval success"]);
        assert_eq!(
            ask(&s, "GET", "/feed/issue/o/r/9", &[]).titles(),
            ["Issue #9 opened by carol: a bug"]
        );
        assert_eq!(
            ask(&s, "GET", "/feed/user/bob", &[]).titles(),
            [
                "o/r: PR #8 closed by bob: not wanted",
                "o/r: bob commented on PR #7: fix &lt;it&gt; &amp; more",
            ]
        );
    }

    #[test]
    fn a_feed_with_an_action_reads_on_until_it_has_its_items() {
        let mut s = served();
        // more events of another action than one read of the index takes
        for n in 0..150 {
            let opened = format!(
                r#""action":"opened","pull_request":{{"number":{},"title":"t","head":{{"sha":"s{n}"}}}},"sender":{{"login":"dan","id":6}}"#,
                100 + n
            );
            s.writer
                .append(event(10 + n, "pull_request", &opened))
                .unwrap();
        }
        wait_for(&s.api, 157);
        // more events of other types than one feed reads: a feed of the
        // merges reads only pull requests
        for n in 0..2100 {
            let push = r#""ref":"refs/heads/master","commits":[],"sender":{"login":"dan","id":6}"#;
            s.writer.append(event(1000 + n, "push", push)).unwrap();
        }
        wait_for(&s.api, 2257);
        let only = ask(&s, "GET", "/feed?last=1&action=merged", &[]);
        assert_eq!(
            only.titles(),
            ["o/r: PR #7 merged by alice: fix &lt;it&gt; &amp; more"]
        );
        assert_eq!(
            ask(&s, "GET", "/feed/type/push?action=merged", &[])
                .titles()
                .len(),
            0
        );
        let merged = ask(&s, "GET", "/feed?type=pull_request&action=merged", &[]);
        assert_eq!(
            merged.titles(),
            ["o/r: PR #7 merged by alice: fix &lt;it&gt; &amp; more"]
        );
        // closed is every close, with the merges
        let closed = ask(
            &s,
            "GET",
            "/feed/repo/o/r?type=pull_request&action=closed",
            &[],
        );
        assert_eq!(closed.titles().len(), 2);
        assert_eq!(
            ask(&s, "GET", "/feed?last=200&action=opened", &[])
                .titles()
                .len(),
            // the 2,000 newest events are pushes: the read ends before
            // it comes to an event that was opened
            0
        );
        assert_eq!(
            ask(
                &s,
                "GET",
                "/feed?last=200&type=issues,pull_request&action=opened",
                &[]
            )
            .titles()
            .len(),
            152
        );
    }

    #[test]
    fn a_feed_that_did_not_change_is_not_sent_again() {
        let mut s = served();
        let first = ask(&s, "GET", "/feed/repo/o/r", &[]);
        let etag = first.etag();
        assert!(
            etag.len() == 36 && etag.starts_with("W/\"") && etag.ends_with('"'),
            "{etag}"
        );
        let strong = etag[2..].to_string();
        // the same document from another address has another ETag: the
        // document names its address
        let other = ask(&s, "GET", "/feed/repo/10", &[]);
        assert_ne!(other.etag(), etag);
        for known in [
            etag.clone(),
            strong.clone(),
            format!("\"x, y\", {etag}"),
            format!("\"x\" ,{strong},\"y\""),
            "*".to_string(),
        ] {
            let again = ask(&s, "GET", "/feed/repo/o/r", &[("If-None-Match", &known)]);
            assert_eq!(again.status, 304, "{known}");
            assert_eq!(again.body, "");
            assert_eq!(again.etag(), etag);
            assert_eq!(again.header("access-control-allow-origin"), Some("*"));
            assert_eq!(again.header("cache-control"), Some(FEED_CACHE));
        }
        let two_lines = [("If-None-Match", "\"x\""), ("If-None-Match", etag.as_str())];
        assert_eq!(ask(&s, "GET", "/feed/repo/o/r", &two_lines).status, 304);
        let part = &etag[..etag.len() - 2];
        let inside = format!("junk{strong}more");
        for unknown in ["\"x\"", part, "x", inside.as_str()] {
            let again = ask(&s, "GET", "/feed/repo/o/r", &[("If-None-Match", unknown)]);
            assert_eq!(again.status, 200, "{unknown}");
        }

        // a CI event is not of the feed: the feed is the same document,
        // and the answer needs no read of it
        s.writer
            .append(event(
                8,
                "check_run",
                r#""check_run":{"name":"eval","head_sha":"abc"}"#,
            ))
            .unwrap();
        wait_for(&s.api, 8);
        let builds = s.api.builds.load(Ordering::Relaxed);
        let same = ask(&s, "GET", "/feed/repo/o/r", &[("If-None-Match", &etag)]);
        assert_eq!(same.status, 304);
        assert_eq!(s.api.builds.load(Ordering::Relaxed), builds);

        s.writer
            .append(event(
                9,
                "issues",
                r#""action":"closed","issue":{"number":9,"title":"a bug"},"sender":{"login":"carol","id":4}"#,
            ))
            .unwrap();
        wait_for(&s.api, 9);
        let changed = ask(&s, "GET", "/feed/repo/o/r", &[("If-None-Match", &etag)]);
        assert_eq!(changed.status, 200);
        assert_ne!(changed.etag(), etag);
        assert_eq!(changed.titles()[0], "Issue #9 closed by carol: a bug");

        // The index changed in a way that is no new event, as after a
        // wipe: the kept ETag is not trusted, the document is built, and
        // it is the same one.
        let etag = changed.etag();
        let key = "http://feeds.test/feed/repo/o/r";
        s.api.etags.lock().unwrap().get_mut(key).unwrap().0 .0 += 1;
        let builds = s.api.builds.load(Ordering::Relaxed);
        let again = ask(&s, "GET", "/feed/repo/o/r", &[("If-None-Match", &etag)]);
        assert_eq!(again.status, 304);
        assert_eq!(s.api.builds.load(Ordering::Relaxed), builds + 1);
    }

    #[test]
    fn a_feed_has_one_address_and_takes_only_its_parameters() {
        let s = served();
        let one = ask(&s, "GET", "/feed/repo/o/r?last=2&type=issues,push", &[]);
        assert_eq!(one.status, 200);
        assert!(one
            .body
            .contains("<id>http://feeds.test/feed/repo/o/r?last=2&amp;type=issues,push</id>"));
        // another form of the address is sent to the one form, before
        // any read: a cache in front keeps one document for the feed
        let builds = s.api.builds.load(Ordering::Relaxed);
        for other in [
            "/feed/repo/o/r?type=push,issues&last=2",
            "/feed/repo/o/r?last=2&type=push%2Cissues",
            "/feed/repo/o/r?last=02&type=push,,issues&",
            "/feed/repo/o/r?last=2&&type=push,issues",
            "/feed/repo/o/r?last=2&type=push,issues",
            "/feed/repo/o/r?last=2&type=push,issues,push",
            "/feed/repo/%6F/r?last=2&type=push,issues",
            "/feed/repo/%6f/%72?last=2&type=issues,push",
        ] {
            let sent = ask(&s, "GET", other, &[]);
            assert_eq!(sent.status, 308, "{other}");
            assert_eq!(
                sent.header("location"),
                Some("/feed/repo/o/r?last=2&type=issues,push"),
                "{other}"
            );
            assert_eq!(sent.header("access-control-allow-origin"), Some("*"));
        }
        assert_eq!(
            ask(&s, "GET", "/feed?last=999", &[]).header("location"),
            Some("/feed?last=200")
        );
        assert_eq!(
            ask(&s, "GET", "/feed?", &[]).header("location"),
            Some("/feed")
        );
        assert_eq!(
            ask(&s, "GET", "/feed?last=50", &[]).header("location"),
            Some("/feed")
        );
        assert_eq!(
            ask(&s, "GET", "/feed/repo/o/r?type=push&last=050", &[]).header("location"),
            Some("/feed/repo/o/r?type=push")
        );
        assert_eq!(s.api.builds.load(Ordering::Relaxed), builds);
        let long = format!("/feed?type={}", "a,".repeat(300));
        assert_eq!(ask(&s, "GET", &long, &[]).status, 400);
        let branch = ask(&s, "GET", "/feed?type=push&ref=a%2Bb,master", &[]);
        assert!(branch
            .body
            .contains("<id>http://feeds.test/feed?type=push&amp;ref=a%2Bb,master</id>"));
        assert_eq!(branch.titles().len(), 1);
        for bad in [
            "/feed?x=1",
            "/feed?since=1h",
            "/feed?last=2&cache=7",
            "/feed?l%61st=2",
            "/feed?action=A",
            "/feed?action=a%20b",
            "/feed?ref=a%20b",
        ] {
            assert_eq!(ask(&s, "GET", bad, &[]).status, 400, "{bad}");
        }
    }

    #[test]
    fn the_address_of_the_site_is_from_the_host_that_was_asked() {
        let with = |host: &str, scheme: Option<&str>| {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::HOST,
                HeaderValue::from_bytes(host.as_bytes()).unwrap(),
            );
            if let Some(scheme) = scheme {
                headers.insert("x-forwarded-proto", HeaderValue::from_str(scheme).unwrap());
            }
            base_url(&headers)
        };
        assert_eq!(
            with("events.example.org", Some("https")),
            "https://events.example.org"
        );
        assert_eq!(with("[::1]:8191", None), "http://[::1]:8191");
        assert_eq!(
            with("feeds.example.org.:8191", None),
            "http://feeds.example.org.:8191"
        );
        assert_eq!(
            with("[::ffff:192.0.2.1]:8191", None),
            "http://[::ffff:192.0.2.1]:8191"
        );
        assert_eq!(with("x", Some("javascript")), "http://x");
        // a host that is no host name is not written into a document
        for odd in [
            "x\"><y", "a b", "a/b", "", "é", "x:abc", "x:", ":80", "a..b", "x:123456", "u@x",
            "[x]", "[abcd]", "[::1", ".", "a..",
        ] {
            assert_eq!(with(odd, None), "http://localhost", "{odd}");
        }
    }

    #[test]
    fn if_none_match_is_a_list_of_tags() {
        let with = |lines: &[&str]| {
            let mut headers = HeaderMap::new();
            for line in lines {
                headers.append(header::IF_NONE_MATCH, HeaderValue::from_str(line).unwrap());
            }
            has_document(&headers, "\"abc\"")
        };
        assert!(with(&["\"abc\""]));
        assert!(with(&["W/\"abc\""]));
        assert!(with(&["\"x\", W/\"abc\" , \"y\""]));
        assert!(with(&["\"x\"", "\"abc\""]));
        assert!(with(&[" * "]));
        assert!(!with(&[]));
        assert!(!with(&["abc"]));
        assert!(!with(&["\"ab\"", "\"abcd\"", "\"x\"abc\"y\""]));
        assert!(!with(&[
            "junk\"abc\"more",
            "\"abc\" \"x\"",
            "\"abc\";",
            "w/\"abc\""
        ]));
        assert!(with(&["\"a,b\",\"abc\""]));
        assert_eq!(
            tags(" W/\"a\" ,\"b, c\",  \"d\" "),
            ["\"a\"", "\"b, c\"", "\"d\""]
        );
        assert_eq!(tags(", ,\"a\",, \"b\","), ["\"a\"", "\"b\""]);
        assert!(tags("").is_empty() && tags(" , ").is_empty());
        assert!(!with(&["\"abc"]));
    }

    #[test]
    fn a_wipe_changes_the_feed_that_had_the_event() {
        let mut s = served();
        let before = ask(&s, "GET", "/feed/repo/o/r", &[]);
        let etag = before.etag();
        assert!(before.body.contains("Issue #9 opened by carol"));
        // the events as a packed file: the same document
        let segment = crate::wal::rotated(&mut s.writer);
        let file = crate::pack::pack_segment(s._dir.path(), &segment)
            .unwrap()
            .unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while s.api.store.stats().files != 1 {
            assert!(Instant::now() < until, "the reader did not take the file");
            std::thread::sleep(Duration::from_millis(20));
        }
        // the file was not read: what the index said before is not sure,
        // and the document is built to know that it is the same
        assert_eq!(s.api.store.generation(), 1);
        let builds = s.api.builds.load(Ordering::Relaxed);
        let packed = ask(&s, "GET", "/feed/repo/o/r", &[("If-None-Match", &etag)]);
        assert_eq!(packed.status, 304);
        assert_eq!(s.api.builds.load(Ordering::Relaxed), builds + 1);

        // What a wipe does: the same file again, with one row blank. The
        // newest event of the feed is the same one as before.
        let mut events: Vec<crate::event::Event> = crate::pack::read_file(&file, 1)
            .unwrap()
            .into_iter()
            .map(|row| row.0)
            .collect();
        assert_eq!(events[5].event, "issues");
        events[5] = crate::pack::wiped(&events[5]);
        std::thread::sleep(Duration::from_millis(20));
        crate::pack::write_file(&crate::wal::parquet_dir(s._dir.path()), &events).unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while s.api.store.stats().events != 6 {
            assert!(Instant::now() < until, "the reader did not see the wipe");
            std::thread::sleep(Duration::from_millis(20));
        }
        let after = ask(&s, "GET", "/feed/repo/o/r", &[("If-None-Match", &etag)]);
        assert_eq!(after.status, 200);
        assert_ne!(after.etag(), etag);
        assert_eq!(after.titles().len(), 5);
        assert!(!after.body.contains("Issue #9"));
    }

    #[test]
    fn a_feed_of_a_pull_request_is_not_one_of_an_issue() {
        let mut s = served();
        // number 9 is an issue: its events are not those of a pull request
        s.writer
            .append(event(
                8,
                "issue_comment",
                r#""action":"created","issue":{"number":9,"title":"a bug"},"comment":{"body":"me too"},"sender":{"login":"bob","id":3}"#,
            ))
            .unwrap();
        wait_for(&s.api, 8);
        let none = ask(&s, "GET", "/feed/pr/o/r/9", &[]);
        assert_eq!((none.status, none.titles().len()), (200, 0));
        assert_eq!(ask(&s, "GET", "/feed/issue/o/r/9", &[]).titles().len(), 2);
        // and the comments on a pull request are only comments
        assert_eq!(ask(&s, "GET", "/feed/pr/o/r/7", &[]).titles().len(), 3);

        // A CI event names number 20, and no event of a pull request 20
        // is there, as after a wipe of it: a comment on number 20 is not
        // taken for one on a pull request.
        s.writer
            .append(event(
                9,
                "check_run",
                r#""check_run":{"name":"eval","head_sha":"zzz","conclusion":"success","pull_requests":[{"number":20}]}"#,
            ))
            .unwrap();
        s.writer
            .append(event(
                10,
                "issue_comment",
                r#""action":"created","issue":{"number":20,"title":"t","pull_request":{}},"comment":{"body":"hi"},"sender":{"login":"bob","id":3}"#,
            ))
            .unwrap();
        wait_for(&s.api, 10);
        assert_eq!(ask(&s, "GET", "/feed/pr/o/r/20", &[]).titles().len(), 0);
        assert_eq!(
            ask(&s, "GET", "/feed/pr/o/r/20?type=check_run", &[]).titles(),
            ["Check eval success"]
        );
    }

    #[test]
    fn a_first_event_of_a_pull_request_changes_a_feed_that_does_not_select_it() {
        let mut s = served();
        s.writer
            .append(event(
                8,
                "issue_comment",
                r#""action":"created","issue":{"number":30,"title":"t","pull_request":{}},"comment":{"body":"hi"},"sender":{"login":"bob","id":3}"#,
            ))
            .unwrap();
        s.writer
            .append(event(
                9,
                "check_run",
                r#""check_run":{"name":"eval","head_sha":"yyy","conclusion":"success","pull_requests":[{"number":30}]}"#,
            ))
            .unwrap();
        wait_for(&s.api, 9);
        let path = "/feed/pr/o/r/30?type=check_run,issue_comment";
        let before = ask(&s, "GET", path, &[]);
        assert_eq!(before.titles(), ["Check eval success"]);
        let etag = before.etag();
        assert_eq!(
            ask(&s, "GET", path, &[("If-None-Match", &etag)]).status,
            304
        );
        // The review says that number 30 is a pull request: the comment
        // is now of the feed. The review itself is not, and the newest
        // event of the selection is the same as before.
        s.writer
            .append(event(
                10,
                "pull_request_review",
                r#""action":"submitted","review":{"state":"approved"},"pull_request":{"number":30,"title":"t","head":{"sha":"yyy"}},"sender":{"login":"carol","id":4}"#,
            ))
            .unwrap();
        wait_for(&s.api, 10);
        let after = ask(&s, "GET", path, &[("If-None-Match", &etag)]);
        assert_eq!(after.status, 200);
        assert_eq!(
            after.titles(),
            ["Check eval success", "bob commented on PR #30: t"]
        );

        // a CI event is not of the feed without CI: no new read for it
        let path = "/feed/pr/o/r/30";
        let etag = ask(&s, "GET", path, &[]).etag();
        s.writer
            .append(event(
                11,
                "check_run",
                r#""check_run":{"name":"eval","head_sha":"yyy","conclusion":"failure","pull_requests":[{"number":30}]}"#,
            ))
            .unwrap();
        wait_for(&s.api, 11);
        let builds = s.api.builds.load(Ordering::Relaxed);
        assert_eq!(
            ask(&s, "GET", path, &[("If-None-Match", &etag)]).status,
            304
        );
        assert_eq!(s.api.builds.load(Ordering::Relaxed), builds);
    }

    #[test]
    fn a_login_that_another_account_takes_is_another_feed() {
        let mut s = served();
        // the newest pull request event of alice, account 2, is also one
        // of account 99
        s.writer
            .append(event(
                8,
                "pull_request",
                r#""action":"review_requested","pull_request":{"number":40,"title":"shared","head":{"sha":"s40"},
                    "requested_reviewers":[{"id":99}]},"sender":{"login":"alice","id":2}"#,
            ))
            .unwrap();
        wait_for(&s.api, 8);
        let path = "/feed/user/alice?type=pull_request";
        let before = ask(&s, "GET", path, &[]);
        assert_eq!(before.titles().len(), 3);
        let etag = before.etag();
        assert_eq!(
            ask(&s, "GET", path, &[("If-None-Match", &etag)]).status,
            304
        );
        // account 99 takes the login: an event of no pull request says so
        s.writer
            .append(event(
                9,
                "push",
                r#""ref":"refs/heads/x","commits":[],"sender":{"login":"alice","id":99}"#,
            ))
            .unwrap();
        wait_for(&s.api, 9);
        let after = ask(&s, "GET", path, &[("If-None-Match", &etag)]);
        assert_eq!(after.status, 200);
        assert_eq!(after.titles().len(), 1);
    }

    #[test]
    fn a_feed_has_the_newest_entries_that_fit_in_the_byte_limit() {
        let mut s = served();
        let pad = "a".repeat(5 << 20);
        for n in 0..8 {
            let push = format!(
                r#""ref":"refs/heads/big{n}","commits":[],"pad":"{pad}","sender":{{"login":"dan","id":6}}"#
            );
            s.writer.append(event(20 + n, "push", &push)).unwrap();
        }
        wait_for(&s.api, 15);
        // 8 events of 5 MiB: 6 are below 32 MiB
        let big = ask(&s, "GET", "/feed?last=8&type=push", &[]);
        let titles = big.titles();
        assert_eq!(titles.len(), 6, "{titles:?}");
        assert_eq!(titles[0], "o/r: dan pushed to big7");
        assert_eq!(titles[5], "o/r: dan pushed to big2");
        // one event above the limit is still an entry
        assert_eq!(FEED_BYTES, 32 << 20);
    }

    #[test]
    fn the_title_of_a_feed_has_the_names_without_escapes() {
        assert_eq!(
            feed_label("/feed/user/dependabot%5Bbot%5D", ""),
            "user dependabot[bot]"
        );
        assert_eq!(feed_label("/feed/repo/o/r%2Ex", ""), "o/r.x");
        assert_eq!(feed_label("/feed/repo/10", "o/r"), "o/r");
        assert_eq!(feed_label("/feed/repo/10", ""), "repository 10");
        assert_eq!(feed_label("/feed/pr/o/r/7", ""), "o/r pull request #7");
        assert_eq!(feed_label("/feed/issue/10/7", "o/r"), "o/r issue #7");
        assert_eq!(feed_label("/feed/org/NixOS", ""), "organization NixOS");
        assert_eq!(feed_label("/feed/type/push", ""), "type push");
        assert_eq!(feed_label("/feed", ""), "all events");
        assert_eq!(feed_label("/feed/user/a%ZZ%", ""), "user a%ZZ%");
    }

    #[test]
    fn a_path_has_one_form() {
        for (asked, plain) in [
            ("/feed/repo/NixOS/nixpkgs", "/feed/repo/NixOS/nixpkgs"),
            ("/feed/repo/%6F/%72", "/feed/repo/o/r"),
            (
                "/feed/user/dependabot[bot]",
                "/feed/user/dependabot%5Bbot%5D",
            ),
            (
                "/feed/user/dependabot%5bbot%5D",
                "/feed/user/dependabot%5Bbot%5D",
            ),
            ("/feed/repo/a%2fb/c", "/feed/repo/a%2Fb/c"),
            ("/feed/repo/a%25b/c%7E", "/feed/repo/a%25b/c~"),
            ("/feed/x%zz%", "/feed/x%25zz%25"),
            ("/feed/a+b@c", "/feed/a%2Bb%40c"),
        ] {
            assert_eq!(plain_path(asked), plain, "{asked}");
            assert_eq!(plain_path(plain), plain, "{plain}");
        }
        for (asked, plain) in [
            ("/feed/pr/000111/0007", "/feed/pr/111/7"),
            ("/feed/issue/o/r/007", "/feed/issue/o/r/7"),
            ("/feed/repo/010", "/feed/repo/10"),
            ("/feed/user/000", "/feed/user/0"),
            // names, also when they are digits
            ("/feed/repo/007/008", "/feed/repo/007/008"),
            ("/feed/pr/007/008/9", "/feed/pr/007/008/9"),
            ("/feed/type/007", "/feed/type/007"),
            (
                "/feed/user/018446744073709551616",
                "/feed/user/018446744073709551616",
            ),
            ("/feed", "/feed"),
        ] {
            assert_eq!(plain_numbers(asked), plain, "{asked}");
        }
        let s = served();
        let sent = ask(&s, "GET", "/feed/user/bob%5fno", &[]);
        assert_eq!(sent.status, 404);
        let sent = ask(&s, "GET", "/feed/pr/010/07", &[]);
        assert_eq!(
            (sent.status, sent.header("location")),
            (308, Some("/feed/pr/10/7"))
        );
        let sent = ask(&s, "GET", "/feed/repo/%6F/r", &[]);
        assert_eq!(
            (sent.status, sent.header("location")),
            (308, Some("/feed/repo/o/r"))
        );
    }

    #[test]
    fn every_answer_is_for_every_origin() {
        let s = served();
        let origin = [("Origin", "https://other.example")];
        for (path, status) in [
            ("/feed", 200),
            ("/feeds.opml", 200),
            ("/stats", 200),
            ("/feed/repo/no/such", 404),
            ("/feed?since=1h", 400),
            ("/feed?payload=none", 400),
            ("/feed?last=x", 400),
            ("/feed?type=BAD", 400),
            ("/no-such-route", 404),
        ] {
            let answer = ask(&s, "GET", path, &origin);
            assert_eq!(answer.status, status, "{path}");
            assert_eq!(
                answer.header("access-control-allow-origin"),
                Some("*"),
                "{path}"
            );
            assert_eq!(
                answer.header("access-control-expose-headers"),
                Some("etag"),
                "{path}"
            );
            assert_eq!(answer.header("x-robots-tag"), Some("noindex"), "{path}");
        }
        // a page that sets a header makes the browser ask first
        for path in ["/feed/repo/o/r", "/events", "/feeds.opml"] {
            let asked = ask(
                &s,
                "OPTIONS",
                path,
                &[
                    ("Origin", "https://other.example"),
                    ("Access-Control-Request-Method", "GET"),
                    (
                        "Access-Control-Request-Headers",
                        "if-none-match,last-event-id",
                    ),
                ],
            );
            assert_eq!(asked.status, 204, "{path}");
            assert_eq!(asked.header("access-control-allow-origin"), Some("*"));
            assert_eq!(asked.header("access-control-allow-headers"), Some("*"));
            assert_eq!(
                asked.header("access-control-allow-methods"),
                Some("get, head, options")
            );
        }
        let head = ask(&s, "HEAD", "/feed", &origin);
        assert_eq!((head.status, head.body.as_str()), (200, ""));
        assert!(head.header("etag").is_some());
    }

    #[test]
    fn the_opml_route_lists_the_feeds_of_the_site() {
        let s = served();
        let list = ask(&s, "GET", "/feeds.opml", &[("X-Forwarded-Proto", "https")]);
        assert_eq!(
            list.header("content-type"),
            Some("text/x-opml; charset=utf-8")
        );
        assert!(list.body.contains(
            r#"text="o/r: releases" xmlUrl="https://feeds.test/feed/repo/10?type=release""#
        ));
    }
}
