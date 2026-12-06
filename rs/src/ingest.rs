//! The write side: receive a delivery, append it to the log, reply.
//! Packing runs behind it and never holds a request.

use crate::event::{extract, Event};
use crate::{pack, wal};
use anyhow::{Context, Result};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::collections::BTreeMap;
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
}

struct Ingest {
    cfg: Config,
    wal: Mutex<wal::Writer>,
    pack: Mutex<mpsc::Sender<PathBuf>>,
    counts: Mutex<BTreeMap<(String, &'static str), u64>>,
}

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn head<'a>(h: &'a HeaderMap, name: &str) -> &'a str {
    h.get(name).and_then(|v| v.to_str().ok()).unwrap_or("")
}

fn signature_ok(secret: &str, body: &[u8], header: &str) -> bool {
    let Some(sig) = header
        .strip_prefix("sha256=")
        .and_then(|h| hex::decode(h).ok())
    else {
        return false;
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(body);
    mac.verify_slice(&sig).is_ok()
}

async fn webhook(State(s): State<Arc<Ingest>>, headers: HeaderMap, body: Bytes) -> Response {
    let mut event_type = String::new();
    let (status, code, message) = s.receive(&headers, &body, &mut event_type);
    *s.counts
        .lock()
        .unwrap()
        .entry((event_type, status))
        .or_default() += 1;
    let delivery = head(&headers, "x-github-delivery");
    let body = if code == StatusCode::OK {
        serde_json::json!({"status": "ok", "message": message, "delivery_id": delivery})
    } else {
        serde_json::json!({"error": message})
    };
    json(code, body.to_string())
}

impl Ingest {
    /// The event type is set only once the request is verified, so a
    /// scanner cannot create metric series.
    fn receive(
        &self,
        h: &HeaderMap,
        body: &[u8],
        event_type: &mut String,
    ) -> (&'static str, StatusCode, &'static str) {
        if !head(h, "content-type").starts_with("application/json") {
            return (
                "bad_content_type",
                StatusCode::BAD_REQUEST,
                "Content-Type must be application/json",
            );
        }
        let (delivery, event) = (head(h, "x-github-delivery"), head(h, "x-github-event"));
        if delivery.is_empty() || event.is_empty() {
            return (
                "missing_headers",
                StatusCode::BAD_REQUEST,
                "Missing required GitHub headers",
            );
        }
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
        *event_type = event.to_string();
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
        if let Err(e) = wal.append(record) {
            eprintln!("ingest: append: {e:#}");
            return (
                "store_error",
                StatusCode::SERVICE_UNAVAILABLE,
                "Failed to store event",
            );
        }
        if wal.size >= self.cfg.rotate_bytes {
            self.rotate(&mut wal);
        }
        ("success", StatusCode::OK, "stored")
    }

    fn rotate(&self, wal: &mut wal::Writer) {
        match wal.rotate() {
            Ok(Some(path)) => {
                let _ = self.pack.lock().unwrap().send(path);
            }
            Ok(None) => {}
            Err(e) => eprintln!("ingest: rotate: {e:#}"),
        }
    }
}

async fn metrics(State(s): State<Arc<Ingest>>) -> String {
    let mut out = String::from("# TYPE octoflow_webhook_requests_total counter\n");
    for ((event, status), n) in s.counts.lock().unwrap().iter() {
        out.push_str(&format!(
            "octoflow_webhook_requests_total{{event_type=\"{event}\",status=\"{status}\"}} {n}\n"
        ));
    }
    let wal = s.wal.lock().unwrap();
    out.push_str(&format!(
        "# TYPE octoflow_wal_next_sequence gauge\noctoflow_wal_next_sequence {}\n",
        wal.next_seq
    ));
    out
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
    let (writer, closed) = wal::Writer::open(&cfg.data)?;
    eprintln!(
        "ingest: next sequence {}, {} segments to pack",
        writer.next_seq,
        closed.len()
    );
    let (tx, rx) = mpsc::channel::<PathBuf>();
    for path in closed {
        tx.send(path)?;
    }
    let data = cfg.data.clone();
    std::thread::Builder::new()
        .name("pack".into())
        .spawn(move || {
            for segment in rx {
                match pack::pack_segment(&data, &segment) {
                    Ok(Some(path)) => eprintln!("pack: {}", path.display()),
                    Ok(None) => {}
                    // the segment stays; the next start packs it
                    Err(e) => eprintln!("pack: {}: {e:#}", segment.display()),
                }
            }
        })?;

    let max_payload = cfg.max_payload;
    let listen = cfg.listen.clone();
    let state = Arc::new(Ingest {
        cfg,
        wal: Mutex::new(writer),
        pack: Mutex::new(tx),
        counts: Mutex::default(),
    });

    let timer = state.clone();
    std::thread::Builder::new()
        .name("sync".into())
        .spawn(move || loop {
            std::thread::sleep(Duration::from_secs(1));
            let mut wal = timer.wal.lock().unwrap();
            if let Err(e) = wal.sync() {
                eprintln!("ingest: sync: {e:#}");
            }
            if wal.opened.elapsed() >= Duration::from_secs(timer.cfg.rotate_secs) {
                timer.rotate(&mut wal);
            }
        })?;

    let app = Router::new()
        .route("/webhook", post(webhook))
        .layer(DefaultBodyLimit::max(max_payload))
        .route("/metrics", get(metrics))
        .route(
            "/health",
            get(|| async { json(StatusCode::OK, r#"{"status":"healthy"}"#.into()) }),
        )
        .with_state(state.clone());
    let listener = listener(&listen)?;
    eprintln!("ingest: listening on {}", listener.local_addr()?);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await?;
    state.wal.lock().unwrap().sync()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
