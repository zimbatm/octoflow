//! The read API: the routes of the SSE reference, over the store.

use crate::event::to_json;
use crate::ingest::{listener, shutdown};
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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const MAX_CLIENTS: usize = 1000;
const CHUNK: usize = 256;

struct Api {
    store: Arc<Store>,
    clients: AtomicUsize,
}

#[derive(Deserialize, Default)]
struct Params {
    last: Option<String>,
    since: Option<String>,
    #[serde(rename = "type")]
    types: Option<String>,
    action: Option<String>,
    payload: Option<String>,
}

fn error(status: StatusCode, message: &str) -> Response {
    let body = serde_json::json!({ "error": message }).to_string();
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
    let (n, unit) = s.split_at(s.len().checked_sub(1)?);
    let n: i64 = n.parse().ok().filter(|n| *n >= 0)?;
    let secs = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => return None,
    };
    Some(now - n.checked_mul(secs * 1000)?)
}

struct Client(Arc<Api>);

impl Drop for Client {
    fn drop(&mut self) {
        self.0.clients.fetch_sub(1, Ordering::Relaxed);
    }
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

    let store = api.store.clone();
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(digits);
    let start = if let Some(id) = resume {
        id
    } else if let Some(since) = &params.since {
        match since_ms(since, chrono::Utc::now().timestamp_millis()) {
            Some(ts) => store.start_since(ts),
            None => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "since must be a time or a duration",
                )
            }
        }
    } else {
        let n = match params.last.as_deref().map(str::parse::<usize>) {
            None => 50,
            Some(Ok(n)) => n.min(1000),
            Some(Err(_)) => return error(StatusCode::BAD_REQUEST, "last must be a number"),
        };
        store.start_last(&filter, n)
    };

    if api.clients.fetch_add(1, Ordering::Relaxed) >= MAX_CLIENTS {
        api.clients.fetch_sub(1, Ordering::Relaxed);
        return error(StatusCode::SERVICE_UNAVAILABLE, "too many clients");
    }
    let client = Client(api.clone());

    let (tx, rx) = mpsc::channel::<Result<Frame, Infallible>>(64);
    tokio::spawn(async move {
        let _client = client;
        let hello = serde_json::json!({"status": "connected", "stream_id": name, "after": start});
        let first = Frame::default()
            .retry(Duration::from_secs(5))
            .event("connected")
            .data(hello.to_string());
        if tx.send(Ok(first)).await.is_err() {
            return;
        }
        let frame = |seq: u64, json: String| Ok(Frame::default().id(seq.to_string()).data(json));
        let mut cursor = start;
        loop {
            // subscribe before the last look at the index, so that no
            // event falls between the two
            let mut live = store.tx.subscribe();
            loop {
                let (seqs, reached) = store.next_matches(&filter, cursor, CHUNK);
                if seqs.is_empty() {
                    cursor = reached;
                    break;
                }
                let reader = store.clone();
                let Ok(events) = tokio::task::spawn_blocking(move || reader.fetch(&seqs)).await
                else {
                    return;
                };
                for (e, f) in events {
                    if !actions.is_empty() && !actions.contains(&f.action) {
                        continue;
                    }
                    if tx
                        .send(frame(e.seq, to_json(&e, &f, with_payload)))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                cursor = reached;
            }
            loop {
                match live.recv().await {
                    Ok(Msg::Event(l)) => {
                        if l.entry.seq <= cursor {
                            continue;
                        }
                        cursor = l.entry.seq;
                        if !store.matches(&filter, &l.entry)
                            || (!actions.is_empty() && !actions.contains(&l.fields.action))
                        {
                            continue;
                        }
                        if tx
                            .send(frame(
                                l.entry.seq,
                                to_json(&l.event, &l.fields, with_payload),
                            ))
                            .await
                            .is_err()
                        {
                            return;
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
        body["stored_since"] = crate::event::rfc3339(ts).into();
    }
    if let Some(ts) = s.last_ts {
        body["last_event"] = crate::event::rfc3339(ts).into();
    }
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
        ],
        body.to_string(),
    )
        .into_response()
}

pub async fn run(data: &std::path::Path, listen: &str) -> Result<()> {
    let api = Arc::new(Api {
        store: Store::open(data)?,
        clients: AtomicUsize::new(0),
    });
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
        .route(
            "/health",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"status":"healthy"}"#,
                )
            }),
        )
        .with_state(api);
    let listener = listener(listen)?;
    eprintln!("serve: listening on {}", listener.local_addr()?);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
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
        assert_eq!(since_ms("soon", now), None);
        assert_eq!(since_ms("", now), None);
    }
}
