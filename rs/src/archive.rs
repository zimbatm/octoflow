//! The backup: upload each packed file once, in order, then let old
//! files go from the disk. It reads only the data directory, so a
//! failure here never reaches the receiver.

use crate::wal;
use anyhow::{Context, Result};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as Key;
use object_store::{ObjectStore, ObjectStoreExt};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

pub struct Config {
    pub data: PathBuf,
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: String,
    pub prefix: String,
    /// 0 keeps every file
    pub retention_days: u64,
}

fn cursor_path(data: &Path) -> PathBuf {
    data.join("archive.cursor")
}

/// The last sequence that is in the bucket.
pub fn read_cursor(data: &Path) -> u64 {
    fs::read_to_string(cursor_path(data))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

fn write_cursor(data: &Path, last: u64) -> Result<()> {
    let tmp = data.join(".archive.cursor.tmp");
    fs::write(&tmp, last.to_string())?;
    fs::File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, cursor_path(data))?;
    Ok(())
}

/// `{prefix}/{YYYY}/{MM}/{DD}/{file name}`, by the day the file was packed.
fn key(prefix: &str, path: &Path) -> Result<Key> {
    let packed: chrono::DateTime<chrono::Utc> = fs::metadata(path)?.modified()?.into();
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("file name")?;
    Ok(Key::from(format!(
        "{prefix}/{}/{name}",
        packed.format("%Y/%m/%d")
    )))
}

async fn pass(cfg: &Config, store: &dyn ObjectStore) -> Result<()> {
    let mut cursor = read_cursor(&cfg.data);
    let files = wal::list_parquet(&cfg.data)?;
    for (_, last, path) in &files {
        if *last <= cursor {
            continue;
        }
        let key = key(&cfg.prefix, path)?;
        let bytes = fs::read(path)?;
        let size = bytes.len();
        store
            .put(&key, bytes.into())
            .await
            .with_context(|| format!("upload {key}"))?;
        write_cursor(&cfg.data, *last)?;
        cursor = *last;
        eprintln!("archive: {key} ({size} bytes)");
    }
    if cfg.retention_days > 0 {
        let keep = Duration::from_secs(cfg.retention_days * 86400);
        // the newest file stays, so the next start still finds its sequence
        for (_, last, path) in files.iter().rev().skip(1) {
            let age = SystemTime::now()
                .duration_since(fs::metadata(path)?.modified()?)
                .unwrap_or_default();
            if *last <= cursor && age > keep {
                fs::remove_file(path)?;
                eprintln!("archive: removed {}", path.display());
            }
        }
    }
    Ok(())
}

pub async fn run(cfg: Config) -> Result<()> {
    let mut builder = AmazonS3Builder::from_env()
        .with_bucket_name(&cfg.bucket)
        .with_region(&cfg.region);
    if let Some(endpoint) = &cfg.endpoint {
        builder = builder
            .with_endpoint(endpoint)
            .with_allow_http(endpoint.starts_with("http://"));
    }
    let store = builder.build()?;
    fs::create_dir_all(wal::parquet_dir(&cfg.data))?;
    eprintln!(
        "archive: bucket {}, prefix {}, after sequence {}",
        cfg.bucket,
        cfg.prefix,
        read_cursor(&cfg.data)
    );
    let mut stop = std::pin::pin!(crate::ingest::shutdown());
    loop {
        if let Err(e) = pass(&cfg, &store).await {
            eprintln!("archive: {e:#}");
        }
        tokio::select! {
            _ = &mut stop => return Ok(()),
            _ = tokio::time::sleep(Duration::from_secs(10)) => {}
        }
    }
}
