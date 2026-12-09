//! The read API: the routes of the SSE reference, over the store.

use crate::event::{rfc3339, to_json};
use crate::ingest::{listener, shutdown};
use crate::metrics;
use crate::store::{Filter, Msg, Store, Thread};
use anyhow::Result;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event as Frame, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use serde::Deserialize;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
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

struct Api {
    store: Arc<Store>,
    data: PathBuf,
    clients: AtomicUsize,
    site: String,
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

async fn stream(
    api: Arc<Api>,
    name: String,
    mut filter: Filter,
    params: Params,
    headers: HeaderMap,
) -> Response {
    let with_payload = match params.payload.as_deref() {
        None => true,
        Some("none") => false,
        Some(_) => return error(StatusCode::BAD_REQUEST, "payload must be none"),
    };
    let types = list(&params.types);
    if types
        .iter()
        .any(|t| !t.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
    {
        return error(
            StatusCode::BAD_REQUEST,
            "type must be a list of event types",
        );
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
    let actions = list(&params.action);
    filter.refs = list(&params.refs);
    let is_ref = |r: &String| {
        r.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._/+-".contains(&b))
    };
    if !filter.refs.iter().all(is_ref) {
        return error(
            StatusCode::BAD_REQUEST,
            "ref must be a list of branch names or full refs",
        );
    }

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
        // the route as the Go server labels it: the kind, not the id
        let route = match name.split('-').next() {
            Some("org") => "org",
            Some("repo") => "repo",
            Some("user") => "user",
            Some("pr") => "pr",
            Some("issue") => "issue",
            Some("type") => "type",
            _ => "all",
        };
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

type Ctx = (State<Arc<Api>>, Query<Params>, HeaderMap);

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
    h: HeaderMap,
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

/// The settings of the landing page: SITE_TITLE, SITE_INTRO, and
/// SITE_STREAMS as "label=/events/repo/1,other=/events/org/2".
fn site_body(title: &str, intro: &str, streams: &str) -> Result<String> {
    let mut list = Vec::new();
    for item in streams.split(',').map(str::trim).filter(|i| !i.is_empty()) {
        let (label, path) = item
            .split_once('=')
            .map(|(l, p)| (l.trim(), p.trim()))
            .filter(|(l, p)| !l.is_empty() && p.starts_with("/events"))
            .ok_or_else(|| anyhow::anyhow!("SITE_STREAMS: want label=/events/..., got {item:?}"))?;
        list.push(serde_json::json!({"label": label, "path": path}));
    }
    let mut body = serde_json::json!({"title": title, "streams": list});
    if !intro.is_empty() {
        body["intro"] = intro.into();
    }
    Ok(body.to_string())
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

pub async fn run(data: &std::path::Path, listen: &str, metrics_listen: String) -> Result<()> {
    let env = |name: &str| std::env::var(name).unwrap_or_default();
    // the name of the Go services, so one setting is for both
    let user_skip: Vec<String> = env("DISPATCH_USER_SKIP_EVENTS")
        .split(',')
        .filter(|t| !t.is_empty())
        .map(str::to_string)
        .collect();
    let title = Some(env("SITE_TITLE"))
        .filter(|t| !t.is_empty())
        .unwrap_or("Octoflow".into());
    let api = Arc::new(Api {
        store: Store::open(data, user_skip)?,
        data: data.to_path_buf(),
        clients: AtomicUsize::new(0),
        site: site_body(&title, &env("SITE_INTRO"), &env("SITE_STREAMS"))?,
        status: Mutex::new(None),
        stop: tokio::sync::watch::channel(false).0,
    });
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
    let app = Router::new()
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
        .with_state(api);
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
        let body = site_body("Octoflow", "", "numtide/x=/events/repo/111").unwrap();
        assert_eq!(
            body,
            r#"{"streams":[{"label":"numtide/x","path":"/events/repo/111"}],"title":"Octoflow"}"#
        );
        assert!(site_body("t", "hello", "")
            .unwrap()
            .contains(r#""intro":"hello""#));
        assert!(site_body("t", "", "nolabel").is_err());
    }
}
