//! The write side: receive a delivery, append it to the log, reply.
//! Packing runs behind it and never holds a request.

use crate::event::{extract, Event};
use crate::{metrics, pack, wal};
use anyhow::{Context, Result};

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::path::PathBuf;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub struct Config {
    pub data: PathBuf,
    pub listen: String,
    pub secret: String,
    pub allowed_orgs: Vec<String>,
    pub max_payload: usize,
    pub rotate_bytes: u64,
    pub rotate_secs: u64,
    /// the sequence of the first event of a directory that has none
    pub first_seq: u64,
    /// where /metrics is served apart from the receiver; empty for nowhere
    pub metrics_listen: String,
}

struct Ingest {
    cfg: Config,
    wal: Mutex<wal::Writer>,
    pack: Mutex<mpsc::Sender<PathBuf>>,
    known: Mutex<Known>,
    /// the memory that the bodies of the requests may take at once, in KiB
    budget: Arc<tokio::sync::Semaphore>,
}

/// The deliveries that are stored, to store none twice: GitHub sends a
/// delivery again under the same id when a person asks for it. Two sets
/// of at most `limit` ids each; a full one takes the place of the older
/// one, so the memory has a bound and an id stays for `limit` to twice
/// `limit` deliveries. An id is 8 bytes of its hash: with a million ids
/// the chance that a new one looks known is one in 10^13.
struct Known {
    now: std::collections::HashSet<u64>,
    before: std::collections::HashSet<u64>,
    limit: usize,
}

/// About three days of nixpkgs, which is how long GitHub keeps a delivery
/// to send it again.
const SEEN_LIMIT: usize = 600_000;

/// 64 MiB, more than two deliveries of the largest size.
const BODY_BUDGET_KIB: usize = 64 * 1024;

impl Known {
    fn new(limit: usize) -> Self {
        Self {
            now: Default::default(),
            before: Default::default(),
            limit,
        }
    }

    fn key(id: &str) -> u64 {
        use sha2::Digest;
        let hash = Sha256::digest(id.as_bytes());
        u64::from_le_bytes(hash[..8].try_into().expect("32 bytes"))
    }

    fn has(&self, id: &str) -> bool {
        let key = Self::key(id);
        self.now.contains(&key) || self.before.contains(&key)
    }

    fn add(&mut self, id: &str) {
        if self.now.len() >= self.limit {
            self.before = std::mem::take(&mut self.now);
        }
        self.now.insert(Self::key(id));
    }

    /// The deliveries on disk, so a start does not forget them. They are
    /// added oldest first: when there are more than the sets hold, the
    /// newest ones stay.
    fn load(data: &std::path::Path, pending: &[PathBuf], limit: usize) -> Result<Self> {
        // the newest files first, until two sets are full
        let mut packed = Vec::new();
        for (_, _, path) in wal::list_parquet(data)?.iter().rev() {
            if packed.len() >= 2 * limit {
                break;
            }
            match pack::read_ids(path) {
                Ok(ids) => packed.extend(ids.into_iter().rev().map(|row| row.0)),
                Err(e) => eprintln!("ingest: {}: {e:#}", path.display()),
            }
        }
        let mut all = Self::new(limit);
        for id in packed.iter().rev() {
            all.add(id);
        }
        // the segments are newer than every file
        for path in pending {
            for event in wal::read_segment(path)?.events {
                all.add(&event.id);
            }
        }
        Ok(all)
    }
}

type Outcome = (&'static str, StatusCode, &'static str);

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn head<'a>(h: &'a HeaderMap, name: &str) -> &'a str {
    h.get(name).and_then(|v| v.to_str().ok()).unwrap_or("")
}

fn signature(header: &str) -> Option<Vec<u8>> {
    let sig = hex::decode(header.strip_prefix("sha256=")?).ok()?;
    (sig.len() == 32).then_some(sig)
}

fn signature_ok(secret: &str, body: &[u8], header: &str) -> bool {
    let Some(sig) = signature(header) else {
        return false;
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(body);
    mac.verify_slice(&sig).is_ok()
}

/// A delivery that carried an event and did not get stored. /status
/// counts these; the read side takes them from this file.
pub fn refused_log(data: &std::path::Path) -> PathBuf {
    wal::state_dir(data).join("refused.log")
}

fn refused(status: &str) -> bool {
    matches!(
        status,
        "store_error" | "too_large" | "invalid_payload" | "read_error"
    )
}

/// What a verified request says about itself, for the metrics. Empty
/// until the signature passed, so a scanner cannot create series.
#[derive(Default)]
struct Seen {
    event_type: String,
    organization: String,
    size: usize,
}

async fn webhook(State(s): State<Arc<Ingest>>, request: Request) -> Response {
    let started = std::time::Instant::now();
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    // a delivery waits for its share of the memory before its body is
    // read, so many large ones at once cannot take more than the budget
    let declared = head(&headers, "content-length")
        .parse::<usize>()
        .unwrap_or(s.cfg.max_payload)
        .min(s.cfg.max_payload);
    let share = (declared / 1024 + 1).min(BODY_BUDGET_KIB) as u32;
    let share = s.budget.clone().acquire_many_owned(share).await.ok();
    let mut seen = Seen::default();
    let (status, code, message) = match s.before_body(&headers) {
        Some(early) => early,
        // up to 25 MiB are read only for a request that can still pass
        None => match axum::body::to_bytes(body, s.cfg.max_payload).await {
            Err(_) => (
                "read_error",
                StatusCode::BAD_REQUEST,
                "Failed to read request body",
            ),
            Ok(body) => {
                let (s2, h2) = (s.clone(), headers.clone());
                // the append waits for the disk; it must not hold a worker
                tokio::task::spawn_blocking(move || {
                    // the share goes when the body goes, not when the
                    // request does: a sender that left must not free it
                    let _share = share;
                    let mut seen = Seen::default();
                    let outcome = s2.receive(&h2, &body, &mut seen);
                    (outcome, seen)
                })
                .await
                .map(|(outcome, s)| {
                    seen = s;
                    outcome
                })
                .unwrap_or((
                    "store_error",
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Failed to store event",
                ))
            }
        },
    };
    let event = [("event_type", seen.event_type.as_str())];
    metrics::inc(
        "octoflow_webhook_requests_total",
        &[
            event[0],
            ("organization", &seen.organization),
            ("status", status),
        ],
    );
    metrics::observe(
        "octoflow_webhook_request_duration_seconds",
        &event,
        metrics::SECONDS,
        started.elapsed().as_secs_f64(),
    );
    if status == "success" {
        metrics::observe(
            "octoflow_webhook_payload_size_bytes",
            &event,
            metrics::BYTES,
            seen.size as f64,
        );
    }
    if refused(status) {
        s.note_refused(status);
    }
    let delivery = head(&headers, "x-github-delivery");
    let body = if code == StatusCode::OK {
        serde_json::json!({"status": "ok", "message": message, "delivery_id": delivery})
    } else {
        serde_json::json!({"error": message})
    };
    json(code, body.to_string())
}

impl Ingest {
    /// What the headers alone decide.
    fn before_body(&self, h: &HeaderMap) -> Option<Outcome> {
        if !head(h, "content-type").starts_with("application/json") {
            return Some((
                "bad_content_type",
                StatusCode::BAD_REQUEST,
                "Content-Type must be application/json",
            ));
        }
        if head(h, "x-github-delivery").is_empty() || head(h, "x-github-event").is_empty() {
            return Some((
                "missing_headers",
                StatusCode::BAD_REQUEST,
                "Missing required GitHub headers",
            ));
        }
        if !self.cfg.secret.is_empty() && signature(head(h, "x-hub-signature-256")).is_none() {
            return Some((
                "invalid_signature",
                StatusCode::UNAUTHORIZED,
                "Invalid signature",
            ));
        }
        let length = head(h, "content-length").parse::<usize>().unwrap_or(0);
        if length > self.cfg.max_payload {
            return Some((
                "too_large",
                StatusCode::PAYLOAD_TOO_LARGE,
                "Payload too large",
            ));
        }
        None
    }

    /// The event type is set only once the request is verified, so a
    /// scanner cannot create metric series.
    fn receive(&self, h: &HeaderMap, body: &[u8], seen: &mut Seen) -> Outcome {
        let (delivery, event) = (head(h, "x-github-delivery"), head(h, "x-github-event"));
        if !self.cfg.secret.is_empty()
            && !signature_ok(&self.cfg.secret, body, head(h, "x-hub-signature-256"))
        {
            return (
                "invalid_signature",
                StatusCode::UNAUTHORIZED,
                "Invalid signature",
            );
        }
        let Ok(fields) = extract(event, body) else {
            seen.event_type = event.to_string();
            return (
                "invalid_payload",
                StatusCode::BAD_REQUEST,
                "Payload is not JSON",
            );
        };
        if !self.cfg.allowed_orgs.is_empty()
            && !self.cfg.allowed_orgs.contains(&fields.organization)
        {
            return (
                "org_not_allowed",
                StatusCode::FORBIDDEN,
                "Organization not allowed",
            );
        }
        seen.event_type = event.to_string();
        seen.organization = fields.organization.clone();
        seen.size = body.len();
        if event == "ping" {
            return ("success_ping", StatusCode::OK, "pong");
        }
        let record = Event {
            seq: 0,
            received_at_ms: chrono::Utc::now().timestamp_millis(),
            id: delivery.to_string(),
            event: event.to_string(),
            hook_id: head(h, "x-github-hook-id").to_string(),
            hook_installation: head(h, "x-github-hook-installation-target-id").to_string(),
            payload: body.to_vec(),
        };
        let mut wal = self.wal.lock().unwrap();
        // under the lock of the log, so two copies that arrive together
        // cannot both pass
        let mut known = self.known.lock().unwrap();
        if known.has(delivery) {
            return ("duplicate", StatusCode::OK, "duplicate");
        }
        let appended = wal.append(record);
        if appended.is_ok() {
            known.add(delivery);
        }
        drop(known);
        // by the count too: after a damaged segment, the next start puts
        // the sequence above its name plus the jump, so a segment has
        // less than that many records
        if appended.is_ok()
            && (wal.size >= self.cfg.rotate_bytes || wal.count >= wal::UNCLEAN_JUMP / 2)
        {
            if let Err(e) = wal.rotate() {
                eprintln!("ingest: rotate: {e:#}");
            }
        }
        self.hand_over(&mut wal);
        match appended {
            Ok(_) => ("success", StatusCode::OK, "stored"),
            Err(e) => {
                eprintln!("ingest: append: {e:#}");
                (
                    "store_error",
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Failed to store event",
                )
            }
        }
    }

    fn hand_over(&self, wal: &mut wal::Writer) {
        let pack = self.pack.lock().unwrap();
        for path in wal.closed.drain(..) {
            let _ = pack.send(path);
        }
    }

    fn note_refused(&self, status: &str) {
        use std::io::Write;
        let line = format!("{} {status}\n", chrono::Utc::now().timestamp_millis());
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(refused_log(&self.cfg.data));
        if let Err(e) = file.and_then(|mut f| f.write_all(line.as_bytes())) {
            eprintln!("ingest: refused.log: {e}");
        }
    }
}

async fn metrics_text() -> String {
    metrics::render()
}

/// The socket that systemd passes, or a new one on `listen`.
pub fn listener(listen: &str) -> Result<tokio::net::TcpListener> {
    use std::os::fd::FromRawFd;
    let ours = std::env::var("LISTEN_PID")
        .ok()
        .and_then(|p| p.parse::<u32>().ok())
        == Some(std::process::id());
    let std_listener = if ours && std::env::var("LISTEN_FDS").as_deref() == Ok("1") {
        // SAFETY: systemd passes the first socket as descriptor 3.
        unsafe { std::net::TcpListener::from_raw_fd(3) }
    } else {
        std::net::TcpListener::bind(listen).with_context(|| format!("listen on {listen}"))?
    };
    std_listener.set_nonblocking(true)?;
    Ok(tokio::net::TcpListener::from_std(std_listener)?)
}

pub async fn shutdown() {
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

pub async fn run(cfg: Config) -> Result<()> {
    if cfg.secret.is_empty() && std::env::var("WEBHOOK_ALLOW_UNSIGNED").as_deref() != Ok("true") {
        anyhow::bail!("WEBHOOK_SECRET is not set; set WEBHOOK_ALLOW_UNSIGNED=true to accept unsigned deliveries");
    }
    // Before the start takes the mark of a clean stop away. A stop that
    // comes in the middle of the start, as a second restart in a deploy,
    // then waits for the end of the start and is a clean stop. With the
    // default action the process would end there with no mark, and the
    // next start would leave a million sequences out for nothing.
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut writer = wal::Writer::open_from(&cfg.data, cfg.first_seq)?;
    // what a packer that was killed left behind
    for entry in std::fs::read_dir(wal::parquet_dir(&cfg.data))?.flatten() {
        if entry.file_name().to_string_lossy().starts_with(".tmp-") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    eprintln!(
        "ingest: next sequence {}, {} segments to pack",
        writer.next_seq,
        writer.closed.len()
    );
    let (tx, rx) = mpsc::channel::<PathBuf>();
    let known = Known::load(&cfg.data, &writer.closed, SEEN_LIMIT)?;
    for path in writer.closed.drain(..) {
        tx.send(path)?;
    }
    let data = cfg.data.clone();
    std::thread::Builder::new()
        .name("pack".into())
        .spawn(move || {
            for segment in rx {
                // in order, and again until it passes: the backup and the
                // read side take the files as one rising sequence
                loop {
                    match pack::pack_segment(&data, &segment) {
                        Ok(Some(path)) => {
                            metrics::inc("octoflow_pack_files_total", &[]);
                            eprintln!("pack: {}", path.display());
                        }
                        Ok(None) => {}
                        Err(e) => {
                            metrics::inc("octoflow_pack_failures_total", &[]);
                            eprintln!("pack: {}: {e:#}", segment.display());
                            std::thread::sleep(Duration::from_secs(5));
                            continue;
                        }
                    }
                    break;
                }
            }
        })?;

    let listen = cfg.listen.clone();
    let state = Arc::new(Ingest {
        cfg,
        wal: Mutex::new(writer),
        known: Mutex::new(known),
        budget: Arc::new(tokio::sync::Semaphore::new(BODY_BUDGET_KIB)),
        pack: Mutex::new(tx),
    });

    let gauge = state.clone();
    metrics::collect(move || {
        let next = gauge.wal.lock().unwrap().next_seq;
        metrics::set("octoflow_wal_next_sequence", &[], next as f64);
    });
    metrics::serve(state.cfg.metrics_listen.clone()).await?;

    let timer = state.clone();
    std::thread::Builder::new()
        .name("rotate".into())
        .spawn(move || loop {
            std::thread::sleep(Duration::from_secs(1));
            let mut wal = timer.wal.lock().unwrap();
            if wal.opened.elapsed() >= Duration::from_secs(timer.cfg.rotate_secs) {
                if let Err(e) = wal.rotate() {
                    eprintln!("ingest: rotate: {e:#}");
                }
            }
            timer.hand_over(&mut wal);
        })?;

    let app = Router::new()
        .route("/webhook", post(webhook))
        .route("/metrics", get(metrics_text))
        .route(
            "/health",
            get(|| async { json(StatusCode::OK, r#"{"status":"healthy"}"#.into()) }),
        )
        .with_state(state.clone());
    let listener = listener(&listen)?;
    eprintln!("ingest: listening on {}", listener.local_addr()?);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = term.recv() => {}
                _ = interrupt.recv() => {}
            }
        })
        .await?;
    state.wal.lock().unwrap().close()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_delivery_is_known_for_one_to_two_limits() {
        let mut seen = Known::new(3);
        for id in ["a", "b", "c"] {
            assert!(!seen.has(id));
            seen.add(id);
        }
        assert!(seen.has("a"));
        // the fourth starts a new set; the first three stay for now
        seen.add("d");
        assert!(seen.has("a") && seen.has("d"));
        for id in ["e", "f", "g"] {
            seen.add(id);
        }
        assert!(!seen.has("a"), "the oldest set is gone");
        assert!(seen.has("d") && seen.has("g"));
    }

    #[test]
    fn a_start_knows_the_deliveries_on_disk() {
        use crate::wal::{rotated, sample, Writer};
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        w.append(sample(1)).unwrap();
        let pending = vec![rotated(&mut w)];
        let seen = Known::load(dir.path(), &pending, 10).unwrap();
        assert!(seen.has("delivery-0"), "from a packed file");
        assert!(seen.has("delivery-1"), "from a segment");
        assert!(!seen.has("delivery-2"));
    }

    #[test]
    fn the_signature_is_the_hmac_that_github_sends() {
        // the example of the GitHub documentation
        let sig = "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17";
        assert!(signature_ok(
            "It's a Secret to Everybody",
            b"Hello, World!",
            sig
        ));
        assert!(!signature_ok("another", b"Hello, World!", sig));
        assert!(!signature_ok(
            "It's a Secret to Everybody",
            b"Hello, World!",
            "sha256=zz"
        ));
        assert!(!signature_ok(
            "It's a Secret to Everybody",
            b"Hello, World!",
            ""
        ));
    }
}
