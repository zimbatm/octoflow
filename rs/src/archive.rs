//! The backup: upload each packed file once, in order, then let old
//! files go from the disk. It reads only the data directory, so a
//! failure here never reaches the receiver.

use crate::{metrics, wal};
use anyhow::{Context, Result};
use futures_util::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as Key;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::HashSet;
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
    pub metrics_listen: String,
}

fn cursor_path(data: &Path) -> PathBuf {
    wal::state_dir(data).join("archive.cursor")
}

/// The last sequence that is in the bucket.
pub fn read_cursor(data: &Path) -> u64 {
    // the second place is where an older version kept it
    [cursor_path(data), data.join("archive.cursor")]
        .iter()
        .find_map(|path| fs::read_to_string(path).ok()?.trim().parse().ok())
        .unwrap_or(0)
}

pub fn write_cursor(data: &Path, last: u64) -> Result<()> {
    fs::create_dir_all(wal::state_dir(data))?;
    let tmp = wal::state_dir(data).join(".archive.cursor.tmp");
    fs::write(&tmp, last.to_string())?;
    fs::File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, cursor_path(data))?;
    fs::File::open(wal::state_dir(data))?.sync_all()?;
    Ok(())
}

/// `{prefix}/{YYYY}/{MM}/{DD}/{file name}`, by the day of the first event
/// of the file. Not by the time of the file: a wipe writes the file
/// again, and its object must keep its name.
pub fn key_of(path: &Path, prefix: &str) -> Result<Key> {
    let first = crate::pack::read_ids(path)?
        .first()
        .map(|row| row.1)
        .context("a packed file with no row")?;
    let day = chrono::DateTime::from_timestamp_millis(first).unwrap_or_default();
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("file name")?;
    Ok(Key::from(format!(
        "{prefix}/{}/{name}",
        day.format("%Y/%m/%d")
    )))
}

/// The bucket, with the credentials of the environment.
pub fn open(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
) -> Result<object_store::aws::AmazonS3> {
    let mut builder = AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .with_region(region);
    if let Some(endpoint) = endpoint {
        builder = builder
            .with_endpoint(endpoint)
            .with_allow_http(endpoint.starts_with("http://"));
    }
    Ok(builder.build()?)
}

pub async fn pass(cfg: &Config, store: &dyn ObjectStore) -> Result<()> {
    // For the whole pass, with the look at the position and at the files
    // inside: a command changes files and their names, and with an
    // import the position too. A wipe changes the object first and the
    // file after it; a file read between the two would put the old
    // object back.
    let Some(_no_command) = crate::admin::shared_lock(&cfg.data)? else {
        return Ok(());
    };
    let mut cursor = read_cursor(&cfg.data);
    let files = wal::list_parquet(&cfg.data)?;
    for (_, last, path) in &files {
        if *last <= cursor {
            continue;
        }
        let key = key_of(path, &cfg.prefix)?;
        let bytes = fs::read(path)?;
        let size = bytes.len();
        store
            .put(&key, bytes.into())
            .await
            .with_context(|| format!("upload {key}"))?;
        write_cursor(&cfg.data, *last)?;
        metrics::inc("octoflow_archive_files_uploaded_total", &[]);
        metrics::add("octoflow_archive_bytes_uploaded_total", &[], size as f64);
        cursor = *last;
        eprintln!("archive: {key} ({size} bytes)");
    }
    // After an import every file has a new name, and each one is in the
    // bucket now. What the bucket has more is from before the import.
    // Until that is gone no file leaves the disk: the list of what stays
    // is the list of the files here.
    let cleanup = crate::import::cleanup_path(&cfg.data);
    if cleanup.exists() {
        let mut current = HashSet::new();
        for (_, _, path) in &files {
            current.insert(key_of(path, &cfg.prefix)?);
        }
        let objects: Vec<_> = store
            .list(Some(&Key::from(cfg.prefix.as_str())))
            .try_collect()
            .await
            .context("list the bucket")?;
        let mut removed = 0;
        for object in objects {
            // only what has the name of a packed file: the prefix can
            // have other things
            let packed = object
                .location
                .filename()
                .is_some_and(|name| wal::parse_parquet_name(name).is_some());
            if packed && !current.contains(&object.location) {
                store
                    .delete(&object.location)
                    .await
                    .with_context(|| format!("remove {}", object.location))?;
                removed += 1;
            }
        }
        fs::remove_file(&cleanup)?;
        fs::File::open(wal::state_dir(&cfg.data))?.sync_all()?;
        eprintln!("archive: after the import, {removed} objects with an old name are removed from the bucket");
        return Ok(());
    }
    if cfg.retention_days > 0 {
        let keep = Duration::from_secs(cfg.retention_days * 86400);
        // oldest first, and stop at the first file that stays, so the
        // files on disk are one range without a hole. The newest file
        // stays in any case: the next start finds its sequence there.
        for (_, last, path) in &files[..files.len().saturating_sub(1)] {
            let age = SystemTime::now()
                .duration_since(fs::metadata(path)?.modified()?)
                .unwrap_or_default();
            if *last > cursor || age <= keep {
                break;
            }
            fs::remove_file(path)?;
            metrics::inc("octoflow_archive_files_removed_total", &[]);
            eprintln!("archive: removed {}", path.display());
        }
    }
    Ok(())
}

pub async fn run(cfg: Config) -> Result<()> {
    let store = open(&cfg.bucket, cfg.endpoint.as_deref(), &cfg.region)?;
    fs::create_dir_all(wal::parquet_dir(&cfg.data))?;
    eprintln!(
        "archive: bucket {}, prefix {}, after sequence {}",
        cfg.bucket,
        cfg.prefix,
        read_cursor(&cfg.data)
    );
    let data = cfg.data.clone();
    metrics::collect(move || {
        let waiting = wal::list_parquet(&data).map_or(0, |files| {
            let cursor = read_cursor(&data);
            files.iter().filter(|f| f.1 > cursor).count()
        });
        metrics::set(
            "octoflow_archive_cursor_sequence",
            &[],
            read_cursor(&data) as f64,
        );
        metrics::set("octoflow_archive_files_waiting", &[], waiting as f64);
    });
    metrics::serve(cfg.metrics_listen.clone()).await?;
    let mut stop = std::pin::pin!(crate::ingest::shutdown());
    let mut failures = 0u32;
    loop {
        match pass(&cfg, &store).await {
            Ok(()) => failures = 0,
            Err(e) => {
                failures += 1;
                metrics::inc("octoflow_archive_failures_total", &[]);
                // the storage answers an error with a page of XML
                let text = format!("{e:#}");
                eprintln!("archive: {}", text.lines().next().unwrap_or_default());
            }
        }
        // a pass that fails may have sent a file before it failed: wait
        // longer each time, up to 5 minutes, and not send it every 10 seconds
        let wait = Duration::from_secs((10u64 << failures.min(5)).min(300));
        tokio::select! {
            _ = &mut stop => return Ok(()),
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pack;
    use crate::wal::{rotated, sample, Writer};
    use futures_util::TryStreamExt;
    use object_store::memory::InMemory;
    #[test]
    fn the_position_counts_where_an_older_version_left_it() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("archive.cursor"), "41\n").unwrap();
        assert_eq!(read_cursor(dir.path()), 41);
        // the new place wins as soon as it has a position
        write_cursor(dir.path(), 57).unwrap();
        assert_eq!(read_cursor(dir.path()), 57);
    }

    fn packed(dir: &Path, w: &mut Writer, n: u64) -> PathBuf {
        w.append(sample(n)).unwrap();
        let seg = rotated(w);
        pack::pack_segment(dir, &seg).unwrap().unwrap()
    }

    fn age(path: &Path, days: u64) {
        let then = SystemTime::now() - Duration::from_secs(days * 86400);
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(then)
            .unwrap();
    }

    #[tokio::test]
    async fn files_are_uploaded_once_and_old_ones_leave_the_disk_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let files: Vec<PathBuf> = (0..4).map(|n| packed(dir.path(), &mut w, n)).collect();
        let cfg = Config {
            data: dir.path().to_path_buf(),
            bucket: "b".into(),
            endpoint: None,
            region: "auto".into(),
            prefix: "github-events-rs".into(),
            retention_days: 30,
            metrics_listen: String::new(),
        };
        let store = InMemory::new();

        pass(&cfg, &store).await.unwrap();
        assert_eq!(read_cursor(dir.path()), 4);
        let keys: Vec<String> = store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(keys.len(), 4);
        // the day of the first event of the file, not of the upload
        let day = "2026/11/30";
        assert!(
            keys.contains(&format!(
                "github-events-rs/{day}/{}",
                wal::parquet_name(1, 1)
            )),
            "{keys:?}"
        );
        assert!(files.iter().all(|f| f.exists()), "no file is old yet");

        // the first, the third and the newest are old; the second is not
        age(&files[0], 31);
        age(&files[2], 31);
        age(&files[3], 31);
        pass(&cfg, &store).await.unwrap();
        let left: Vec<bool> = files.iter().map(|f| f.exists()).collect();
        assert_eq!(left, vec![false, true, true, true]);

        // a later file is uploaded once; the files before it are not sent again
        let late = packed(dir.path(), &mut w, 4);
        age(&late, 31);
        let before = store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len();
        pass(&cfg, &store).await.unwrap();
        assert_eq!(
            store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            before + 1
        );
        assert_eq!(read_cursor(dir.path()), 5);
    }
}
