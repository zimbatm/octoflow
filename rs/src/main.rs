mod archive;
mod event;
mod ingest;
mod metrics;
mod pack;
mod sse;
mod store;
mod wal;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use hmac::{Hmac, KeyInit, Mac};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(about = "GitHub webhook events: receive, keep, stream")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Receive deliveries and write them to the data directory
    Ingest {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        #[arg(long, env = "WEBHOOK_LISTEN_ADDR", default_value = "127.0.0.1:8180")]
        listen: String,
        #[arg(
            long,
            env = "WEBHOOK_SECRET",
            default_value = "",
            hide_env_values = true
        )]
        secret: String,
        /// Comma-separated logins; empty accepts every organization
        #[arg(long, env = "WEBHOOK_ALLOWED_ORGS", default_value = "")]
        allowed_orgs: String,
        #[arg(long, default_value_t = 64 << 20)]
        rotate_bytes: u64,
        #[arg(long, env = "OCTOFLOW_ROTATE_SECS", default_value_t = 300)]
        rotate_secs: u64,
    },
    /// Serve the SSE API from the data directory
    Serve {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        #[arg(long, env = "SSE_LISTEN_ADDR", default_value = "127.0.0.1:8181")]
        listen: String,
    },
    /// Upload the packed files to S3 and apply the retention
    Archive {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        #[arg(long, env = "S3_BUCKET")]
        bucket: String,
        #[arg(long, env = "S3_ENDPOINT")]
        endpoint: Option<String>,
        #[arg(long, env = "AWS_REGION", default_value = "auto")]
        region: String,
        #[arg(long, env = "S3_KEY_PREFIX", default_value = "github-events-rs")]
        prefix: String,
        /// Days that an uploaded file stays on the disk; 0 keeps all
        #[arg(long, env = "OCTOFLOW_RETENTION_DAYS", default_value_t = 30)]
        retention_days: u64,
    },
    /// Send the events of archive files to a receiver, as GitHub would
    Replay {
        #[arg(long, default_value = "127.0.0.1:8180")]
        to: String,
        #[arg(
            long,
            env = "WEBHOOK_SECRET",
            default_value = "",
            hide_env_values = true
        )]
        secret: String,
        files: Vec<PathBuf>,
    },
    /// Compare the data directory with the archive files it was fed
    Verify {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        files: Vec<PathBuf>,
    },
}

fn replay(to: &str, secret: &str, files: &[PathBuf]) -> Result<()> {
    let mut conn = std::net::TcpStream::connect(to).with_context(|| format!("connect to {to}"))?;
    conn.set_nodelay(true)?;
    let started = std::time::Instant::now();
    let (mut sent, mut refused) = (0u64, 0u64);
    for file in files {
        let result = pack::scan(file, None, &mut |_, e, _| {
            let mut mac =
                Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).expect("any key length");
            mac.update(&e.payload);
            let head = format!(
                "POST /webhook HTTP/1.1\r\nHost: replay\r\nContent-Type: application/json\r\n\
                 X-GitHub-Delivery: {}\r\nX-GitHub-Event: {}\r\nX-GitHub-Hook-ID: {}\r\n\
                 X-GitHub-Hook-Installation-Target-ID: {}\r\nX-Hub-Signature-256: sha256={}\r\n\
                 Content-Length: {}\r\n\r\n",
                e.id,
                e.event,
                e.hook_id,
                e.hook_installation,
                hex::encode(mac.finalize().into_bytes()),
                e.payload.len()
            );
            conn.write_all(head.as_bytes())?;
            conn.write_all(&e.payload)?;
            let status = read_response(&mut conn)?;
            sent += 1;
            if status != 200 {
                refused += 1;
                eprintln!("replay: {} {} got {status}", e.event, e.id);
            }
            Ok(())
        });
        if let Err(e) = result {
            println!("replay: stopped after {sent} acknowledged deliveries");
            return Err(e);
        }
    }
    let secs = started.elapsed().as_secs_f64();
    println!(
        "replay: {sent} sent, {refused} refused, {secs:.1} s, {:.0} per second",
        sent as f64 / secs
    );
    if refused > 0 {
        bail!("{refused} deliveries were refused");
    }
    Ok(())
}

fn read_response(conn: &mut std::net::TcpStream) -> Result<u16> {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    while !buf.ends_with(b"\r\n\r\n") {
        if conn.read(&mut byte)? == 0 {
            bail!("the receiver closed the connection");
        }
        buf.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&buf).to_lowercase();
    let status = head
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .context("no status")?;
    let len: usize = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length:"))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0);
    conn.read_exact(&mut vec![0u8; len])?;
    Ok(status)
}

/// What must be equal between an archive row and a stored event.
#[derive(PartialEq, Debug)]
struct Digest {
    id: String,
    event: String,
    hooks: (String, String),
    payload: [u8; 32],
    fields: event::Fields,
}

fn digest(e: event::Event, mut f: event::Fields) -> Digest {
    use sha2::Digest as _;
    // the archive has no number column
    f.number = 0;
    f.git_ref = String::new();
    Digest {
        id: e.id,
        event: e.event,
        hooks: (e.hook_id, e.hook_installation),
        payload: sha2::Sha256::digest(&e.payload).into(),
        fields: f,
    }
}

fn verify(data: &Path, files: &[PathBuf]) -> Result<()> {
    let mut stored = Vec::new();
    let mut seqs = Vec::new();
    for (first, _, path) in wal::list_parquet(data)? {
        pack::scan(&path, None, &mut |row, e, f| {
            seqs.push(first + row as u64);
            stored.push(digest(e, f));
            Ok(())
        })?;
    }
    let packed = stored.len();
    for (_, path) in wal::list_segments(data)? {
        for e in wal::read_segment(&path)?.events {
            let f = event::extract(&e.event, &e.payload).unwrap_or_default();
            seqs.push(e.seq);
            stored.push(digest(e, f));
        }
    }
    let mut source = Vec::new();
    for file in files {
        pack::scan(file, None, &mut |_, e, f| {
            source.push(digest(e, f));
            Ok(())
        })?;
    }
    println!(
        "verify: {} in the archive files, {} stored ({packed} packed, {} in segments)",
        source.len(),
        stored.len(),
        stored.len() - packed
    );
    let gaps = seqs.windows(2).filter(|w| w[1] != w[0] + 1).count();
    let mut wrong = 0;
    for (i, (want, got)) in source.iter().zip(&stored).enumerate() {
        if want != got {
            wrong += 1;
            if wrong <= 10 {
                eprintln!("verify: event {i} differs\n  archive {want:?}\n  stored  {got:?}");
            }
        }
    }
    if gaps > 0 {
        println!("verify: {gaps} gaps in the sequence; a start after an unclean stop leaves one");
    }
    if wrong > 0 || source.len() != stored.len() {
        bail!(
            "{wrong} events differ, {} missing or extra",
            source.len().abs_diff(stored.len())
        );
    }
    println!(
        "verify: every event is stored once, in order, with the same payload and routing fields"
    );
    Ok(())
}

fn main() -> Result<()> {
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
    };
    // /metrics apart from the public routes, as the Go services have it
    let metrics_listen = std::env::var("METRICS_LISTEN_ADDR").unwrap_or_default();
    match Cli::parse().command {
        Command::Ingest {
            data_dir,
            listen,
            secret,
            allowed_orgs,
            rotate_bytes,
            rotate_secs,
        } => {
            let cfg = ingest::Config {
                data: data_dir,
                listen,
                secret,
                allowed_orgs: allowed_orgs
                    .split(',')
                    .filter(|o| !o.is_empty())
                    .map(str::to_string)
                    .collect(),
                max_payload: 25 << 20,
                metrics_listen,
                rotate_bytes,
                rotate_secs,
            };
            runtime()?.block_on(ingest::run(cfg))
        }
        Command::Serve { data_dir, listen } => {
            runtime()?.block_on(sse::run(&data_dir, &listen, metrics_listen))
        }
        Command::Archive {
            data_dir,
            bucket,
            endpoint,
            region,
            prefix,
            retention_days,
        } => {
            let cfg = archive::Config {
                metrics_listen,
                data: data_dir,
                bucket,
                endpoint,
                region,
                prefix,
                retention_days,
            };
            runtime()?.block_on(archive::run(cfg))
        }
        Command::Replay { to, secret, files } => replay(&to, &secret, &files),
        Command::Verify { data_dir, files } => verify(&data_dir, &files),
    }
}
