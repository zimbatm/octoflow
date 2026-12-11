mod admin;
mod archive;
mod event;
mod feed;
mod import;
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

/// Where the packed files and the daily files are in S3.
#[derive(clap::Args)]
struct Bucket {
    #[arg(long, env = "S3_BUCKET")]
    bucket: Option<String>,
    #[arg(long, env = "S3_ENDPOINT")]
    endpoint: Option<String>,
    #[arg(long, env = "AWS_REGION", default_value = "auto")]
    region: String,
    /// First path element of the packed files in the bucket. No default: a
    /// command with a wrong one reads or writes the objects of another
    /// data directory. Needed when the command works on the bucket.
    #[arg(long, env = "S3_KEY_PREFIX", value_parser = key_prefix)]
    prefix: Option<String>,
    /// `{prefix}-daily` when not set
    #[arg(long, env = "S3_DAILY_PREFIX", value_parser = key_prefix)]
    daily_prefix: Option<String>,
}

/// A prefix that names a place in the bucket: an empty one is the whole
/// bucket, with the objects of every data directory.
fn key_prefix(s: &str) -> Result<String, String> {
    if s.is_empty() || s.starts_with('/') || s.ends_with('/') || s.contains("//") {
        return Err(format!(
            "{s:?} is not a key prefix such as github-events: not empty, no / at an end and no //"
        ));
    }
    Ok(s.to_string())
}

impl Bucket {
    fn packed(&self) -> Result<&str> {
        self.prefix.as_deref().context(
            "S3_KEY_PREFIX is not set: the first path element of the packed files in the bucket",
        )
    }

    fn daily(&self) -> Result<String> {
        match &self.daily_prefix {
            Some(daily) => Ok(daily.clone()),
            None => Ok(format!("{}-daily", self.packed()?)),
        }
    }

    fn open(&self) -> Result<object_store::aws::AmazonS3> {
        let bucket = self.bucket.as_deref().context("S3_BUCKET is not set")?;
        archive::open(bucket, self.endpoint.as_deref(), &self.region)
    }
}

fn date(s: &str) -> Result<chrono::NaiveDate, String> {
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .map_err(|_| format!("{s:?} is not a date such as 2026-12-06"))
}

fn list(s: &Option<String>) -> Vec<String> {
    s.as_deref()
        .unwrap_or("")
        .split(',')
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect()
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
        /// The sequence of the first event of a data directory that has
        /// none. Above 1 it leaves room for `import` to put older events
        /// in front
        #[arg(
            long,
            env = "OCTOFLOW_FIRST_SEQUENCE",
            default_value_t = 1,
            value_parser = clap::value_parser!(u64).range(1..=1_000_000_000_000_000)
        )]
        first_sequence: u64,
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
        /// First path element of the packed files in the bucket. No default: a
        /// command with a wrong one reads or writes the objects of another
        /// data directory.
        #[arg(long, env = "S3_KEY_PREFIX", value_parser = key_prefix)]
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
        /// Deliveries in a second; without it, as fast as the receiver answers
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        rate: Option<u32>,
        files: Vec<PathBuf>,
    },
    /// Write one Parquet file per UTC day to S3, from the packed files
    Compact {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        #[command(flatten)]
        bucket: Bucket,
        /// One day; without --day and --from, yesterday
        #[arg(long, value_parser = date, conflicts_with = "from")]
        day: Option<chrono::NaiveDate>,
        #[arg(long, value_parser = date)]
        from: Option<chrono::NaiveDate>,
        /// Yesterday when not set
        #[arg(long, value_parser = date, requires = "from")]
        to: Option<chrono::NaiveDate>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Download the packed files of S3 that the disk does not have; the
    /// receiver must not run
    Restore {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        #[command(flatten)]
        bucket: Bucket,
        /// Only the files of this day and later
        #[arg(long, value_parser = date)]
        from: Option<chrono::NaiveDate>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Put the events of an archive that are older than those of the
    /// data directory in front of them. The directory must have events and begin above
    /// sequence 1 (ingest --first-sequence)
    Import {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        #[command(flatten)]
        bucket: Bucket,
        /// Where the daily files of the archive are in the bucket
        #[arg(
            long,
            env = "S3_SOURCE_DAILY_PREFIX",
            default_value = "github-events-daily",
            value_parser = key_prefix
        )]
        source_daily_prefix: String,
        /// The first day of the history; 30 days before the first event
        /// of the directory when not set
        #[arg(long, value_parser = date)]
        from: Option<chrono::NaiveDate>,
        /// Daily files on the disk, oldest first, in place of the bucket
        #[arg(conflicts_with = "from")]
        files: Vec<PathBuf>,
    },
    /// Remove the selected events from the packed files, from S3 and from
    /// the daily files; every selector given must match
    Wipe {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        #[command(flatten)]
        bucket: Bucket,
        /// Delivery ids, separated by commas
        #[arg(long)]
        id: Option<String>,
        /// Event types, separated by commas
        #[arg(long)]
        event: Option<String>,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        org: Option<String>,
        #[arg(long)]
        user: Option<u64>,
        #[arg(long)]
        pr: Option<u64>,
        #[arg(long)]
        issue: Option<u64>,
        #[arg(long, value_parser = date)]
        from: Option<chrono::NaiveDate>,
        /// The day of --from when not set
        #[arg(long, value_parser = date, requires = "from")]
        to: Option<chrono::NaiveDate>,
        /// Days whose daily file is searched also when no packed file
        /// has a match, separated by commas
        #[arg(long, value_parser = date, value_delimiter = ',')]
        daily_day: Vec<chrono::NaiveDate>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Compare a data directory with archive files of the same period, by
    /// delivery id: for two systems that got the same deliveries
    Compare {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        /// Seconds left out at each end of the common period, where one
        /// side may have a delivery that the other has in its next file
        #[arg(long, default_value_t = 120)]
        margin_secs: i64,
        files: Vec<PathBuf>,
    },
    /// Compare the data directory with the archive files it was fed
    Verify {
        #[arg(long, env = "OCTOFLOW_DATA_DIR")]
        data_dir: PathBuf,
        files: Vec<PathBuf>,
    },
}

fn replay(to: &str, secret: &str, rate: Option<u32>, files: &[PathBuf]) -> Result<()> {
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
            if let Some(rate) = rate {
                let due = std::time::Duration::from_secs_f64(sent as f64 / rate as f64);
                std::thread::sleep(due.saturating_sub(started.elapsed()));
            }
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
    f.users.clear();
    f.head_sha.clear();
    f.prs.clear();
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

/// The ids of both sides in the period that both cover, and what each
/// side has alone. The order and the exact times may differ: two
/// receivers take one delivery at two moments.
fn compare(data: &Path, margin_secs: i64, files: &[PathBuf]) -> Result<()> {
    use std::collections::HashMap;
    let mut stored: HashMap<String, i64> = HashMap::new();
    for (_, _, path) in wal::list_parquet(data)? {
        stored.extend(pack::read_ids(&path)?);
    }
    for (_, path) in wal::list_segments(data)? {
        stored.extend(
            wal::read_segment(&path)?
                .events
                .into_iter()
                .map(|e| (e.id, e.received_at_ms)),
        );
    }
    let mut archive: HashMap<String, i64> = HashMap::new();
    for file in files {
        archive.extend(pack::read_ids(file)?);
    }
    let span = |m: &HashMap<String, i64>| Some((*m.values().min()?, *m.values().max()?));
    let (Some(s), Some(a)) = (span(&stored), span(&archive)) else {
        bail!("one side has no event");
    };
    let (from, to) = (
        s.0.max(a.0) + margin_secs * 1000,
        s.1.min(a.1) - margin_secs * 1000,
    );
    if from >= to {
        bail!("the two sides have no common period");
    }
    let within = |ts: i64| ts >= from && ts <= to;
    let alone = |one: &HashMap<String, i64>, other: &HashMap<String, i64>| {
        let mut ids: Vec<(i64, &str)> = one
            .iter()
            .filter(|(id, ts)| within(**ts) && !other.contains_key(*id))
            .map(|(id, ts)| (*ts, id.as_str()))
            .collect();
        ids.sort();
        ids.into_iter()
            .map(|(ts, id)| format!("{} {id}", event::rfc3339(ts)))
            .collect::<Vec<_>>()
    };
    let count = |m: &HashMap<String, i64>| m.values().filter(|ts| within(**ts)).count();
    let (only_archive, only_stored) = (alone(&archive, &stored), alone(&stored, &archive));
    println!(
        "compare: from {} to {}",
        event::rfc3339(from),
        event::rfc3339(to)
    );
    println!(
        "compare: {} in the archive files, {} in the data directory",
        count(&archive),
        count(&stored)
    );
    for (name, ids) in [
        ("only in the archive files", &only_archive),
        ("only in the data directory", &only_stored),
    ] {
        println!("compare: {} {name}", ids.len());
        for id in ids.iter().take(20) {
            println!("  {id}");
        }
    }
    if !only_archive.is_empty() || !only_stored.is_empty() {
        bail!("the two sides differ");
    }
    println!("compare: both sides have the same deliveries");
    Ok(())
}

fn main() -> Result<()> {
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            // file reads of replays and appends to the log; the default of
            // 512 threads is more memory than the units may use
            .max_blocking_threads(64)
            .enable_all()
            .build()
    };
    // /metrics apart from the public routes
    let metrics_listen = std::env::var("METRICS_LISTEN_ADDR").unwrap_or_default();
    match Cli::parse().command {
        Command::Ingest {
            data_dir,
            listen,
            secret,
            allowed_orgs,
            rotate_bytes,
            rotate_secs,
            first_sequence,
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
                first_seq: first_sequence,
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
        Command::Replay {
            to,
            secret,
            rate,
            files,
        } => replay(&to, &secret, rate, &files),
        Command::Compact {
            data_dir,
            bucket,
            day,
            from,
            to,
            dry_run,
        } => {
            let last = to.unwrap_or_else(admin::yesterday);
            let store = bucket.open()?;
            let daily = bucket.daily()?;
            let runtime = runtime()?;
            let days: Option<Vec<chrono::NaiveDate>> = match (day, from) {
                (Some(day), _) => Some(vec![day]),
                (None, Some(from)) => Some(from.iter_days().take_while(|d| *d <= last).collect()),
                // the timer: yesterday, and the days that it missed
                (None, None) => None,
            };
            runtime.block_on(admin::compact(
                &data_dir,
                &store,
                &daily,
                days.as_deref(),
                dry_run,
            ))
        }
        Command::Import {
            data_dir,
            bucket,
            source_daily_prefix,
            from,
            files,
        } => {
            // files on the disk are the source: no look at the bucket then
            let store = (files.is_empty() && bucket.bucket.is_some())
                .then(|| bucket.open())
                .transpose()?;
            let source = store.as_ref().map(|s| {
                (
                    s as &dyn object_store::ObjectStore,
                    source_daily_prefix.as_str(),
                )
            });
            runtime()?.block_on(import::import(&data_dir, source, &files, from))
        }
        Command::Restore {
            data_dir,
            bucket,
            from,
            dry_run,
        } => {
            let store = bucket.open()?;
            runtime()?.block_on(admin::restore(
                &data_dir,
                &store,
                bucket.packed()?,
                from,
                dry_run,
            ))
        }
        Command::Wipe {
            data_dir,
            bucket,
            id,
            event,
            repo,
            org,
            user,
            pr,
            issue,
            from,
            to,
            daily_day,
            dry_run,
        } => {
            let selector = admin::Selector {
                ids: list(&id),
                events: list(&event),
                repo,
                org,
                user,
                pr,
                issue,
                from,
                to,
                daily_days: daily_day,
            };
            // without a bucket only the disk is wiped
            let store = bucket.bucket.is_some().then(|| bucket.open()).transpose()?;
            let places = match &store {
                Some(_) => Some((bucket.packed()?, bucket.daily()?)),
                None => None,
            };
            let target = store
                .as_ref()
                .zip(places.as_ref())
                .map(|(s, (packed, daily))| {
                    (
                        s as &dyn object_store::ObjectStore,
                        *packed,
                        Some(daily.as_str()),
                    )
                });
            let place = match &bucket.bucket {
                Some(name) => format!(
                    "{name} at {}",
                    archive::endpoint(bucket.endpoint.as_deref())
                        .unwrap_or_else(|| bucket.region.clone())
                ),
                None => "the disk only".to_string(),
            };
            runtime()?.block_on(admin::wipe(&data_dir, &place, target, &selector, dry_run))
        }
        Command::Compare {
            data_dir,
            margin_secs,
            files,
        } => compare(&data_dir, margin_secs, &files),
        Command::Verify { data_dir, files } => verify(&data_dir, &files),
    }
}
