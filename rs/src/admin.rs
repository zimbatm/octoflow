//! Commands that a person or a timer runs beside the three services:
//! the daily file, the restore of a lost disk, and the wipe of events.
//! Each one reads and writes the data directory and the bucket; none
//! talks to a service.

use crate::archive;
use crate::event::{extract, is_issue_type, is_pr_type, Event, Fields};
use crate::{pack, wal};
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use futures_util::TryStreamExt;
use object_store::path::Path as Key;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::path::Path;

fn day_start(day: NaiveDate) -> i64 {
    day.and_hms_opt(0, 0, 0)
        .expect("midnight")
        .and_utc()
        .timestamp_millis()
}

fn day_of(ms: i64) -> NaiveDate {
    chrono::DateTime::from_timestamp_millis(ms)
        .unwrap_or_default()
        .date_naive()
}

pub fn yesterday() -> NaiveDate {
    chrono::Utc::now().date_naive() - chrono::Days::new(1)
}

/// Writes `{daily}/{day}.parquet` for each day from the packed files on
/// the disk: every event received on that UTC day, sorted by time and
/// then id, each id once. A second run writes the same file.
pub async fn compact(
    data: &Path,
    store: &dyn ObjectStore,
    daily: &str,
    days: &[NaiveDate],
    dry_run: bool,
) -> Result<()> {
    // the time of the first and the last row of each file
    let mut spans = Vec::new();
    for (_, _, path) in wal::list_parquet(data)? {
        let ids = pack::read_ids(&path)?;
        if let (Some(first), Some(last)) = (ids.first(), ids.last()) {
            spans.push((path, first.1, last.1));
        }
    }
    for day in days {
        let (from, to) = (day_start(*day), day_start(*day + chrono::Days::new(1)));
        fs::create_dir_all(wal::state_dir(data))?;
        let tmp = wal::state_dir(data).join(format!(".daily-{day}.parquet"));
        let mut writer = pack::DailyWriter::create(&tmp)?;
        let mut seen = HashSet::new();
        let mut group: Vec<(Event, Fields)> = Vec::new();
        let (mut bytes, mut files, mut duplicates) = (0usize, 0, 0);
        for (path, first, last) in &spans {
            if *last < from || *first >= to {
                continue;
            }
            files += 1;
            pack::scan(path, None, &mut |_, e, f| {
                if pack::is_wiped(&e) || e.received_at_ms < from || e.received_at_ms >= to {
                    return Ok(());
                }
                if !seen.insert(e.id.clone()) {
                    duplicates += 1;
                    return Ok(());
                }
                bytes += e.payload.len();
                group.push((e, f));
                Ok(())
            })?;
            // about 64 MiB of payload per row group, as the daily file of
            // the Go services. The rows of the last instant stay for the
            // next group, so that the order by id holds across groups.
            if bytes >= 64 << 20 {
                let last_ts = group.last().map_or(0, |r| r.0.received_at_ms);
                let cut = group.partition_point(|r| r.0.received_at_ms < last_ts);
                let rest = group.split_off(cut);
                group.sort_by(|a, b| {
                    (a.0.received_at_ms, &a.0.id).cmp(&(b.0.received_at_ms, &b.0.id))
                });
                writer.group(&group)?;
                bytes = rest.iter().map(|r| r.0.payload.len()).sum();
                group = rest;
            }
        }
        group.sort_by(|a, b| (a.0.received_at_ms, &a.0.id).cmp(&(b.0.received_at_ms, &b.0.id)));
        writer.group(&group)?;
        let rows = writer.finish()?;
        let key = Key::from(format!("{daily}/{day}.parquet"));
        let state = if rows == 0 {
            "none"
        } else if dry_run {
            "dry-run"
        } else {
            store
                .put(&key, fs::read(&tmp)?.into())
                .await
                .with_context(|| format!("upload {key}"))?;
            "written"
        };
        fs::remove_file(&tmp)?;
        println!("compact {day}: files={files} events={rows} duplicates={duplicates} daily={state} key={key}");
    }
    Ok(())
}

/// Downloads the packed files of the bucket that the disk does not
/// have, for a host that lost its data directory. The receiver must not
/// run: it would give new deliveries the sequences of the files.
pub async fn restore(
    data: &Path,
    store: &dyn ObjectStore,
    prefix: &str,
    from: Option<NaiveDate>,
    dry_run: bool,
) -> Result<()> {
    fs::create_dir_all(wal::wal_dir(data))?;
    fs::create_dir_all(wal::parquet_dir(data))?;
    if !wal::list_segments(data)?.is_empty() {
        bail!("the data directory has log segments: stop the receiver and move them away, or let it pack them, before a restore");
    }
    let local: HashSet<u64> = wal::list_parquet(data)?.iter().map(|f| f.0).collect();
    let objects: Vec<_> = store
        .list(Some(&Key::from(prefix)))
        .try_collect()
        .await
        .context("list the bucket")?;
    let (mut got, mut bytes, mut newest) = (0, 0, 0);
    for object in objects {
        let key = object.location.to_string();
        let Some(name) = key.rsplit('/').next() else {
            continue;
        };
        let Some((first, last)) = wal::parse_parquet_name(name) else {
            continue;
        };
        // {prefix}/{YYYY}/{MM}/{DD}/{name}
        let day = key
            .strip_prefix(&format!("{prefix}/"))
            .and_then(|k| k.get(..10))
            .and_then(|d| NaiveDate::parse_from_str(d, "%Y/%m/%d").ok());
        if local.contains(&first) || from.is_some_and(|f| day.is_some_and(|d| d < f)) {
            continue;
        }
        got += 1;
        bytes += object.size;
        newest = newest.max(last);
        if dry_run {
            continue;
        }
        let body = store.get(&object.location).await?.bytes().await?;
        let dir = wal::parquet_dir(data);
        let tmp = dir.join(format!(".tmp-{name}"));
        fs::write(&tmp, &body)?;
        fs::rename(&tmp, dir.join(name))?;
    }
    if !dry_run && newest > archive::read_cursor(data) {
        // these files are in the bucket: the backup must not send them again
        archive::write_cursor(data, newest)?;
    }
    println!(
        "restore: {got} files, {bytes} bytes{}",
        if dry_run { ", dry run" } else { "" }
    );
    Ok(())
}

/// What a wipe removes. Every selector that is given must match.
#[derive(Default)]
pub struct Selector {
    pub ids: Vec<String>,
    pub events: Vec<String>,
    pub repo: Option<String>,
    pub org: Option<String>,
    pub user: Option<u64>,
    pub pr: Option<u64>,
    pub issue: Option<u64>,
    pub from: Option<NaiveDate>,
    pub to: Option<NaiveDate>,
}

impl Selector {
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
            && self.events.is_empty()
            && self.repo.is_none()
            && self.org.is_none()
            && self.user.is_none()
            && self.pr.is_none()
            && self.issue.is_none()
            && self.from.is_none()
    }

    fn matches(&self, e: &Event) -> bool {
        if pack::is_wiped(e) {
            return false;
        }
        // from the payload, not from the columns: a file of an older
        // version does not have them all
        let f = extract(&e.event, &e.payload).unwrap_or_default();
        let kind = e.event.as_str();
        (self.ids.is_empty() || self.ids.contains(&e.id))
            && (self.events.is_empty() || self.events.iter().any(|t| t == kind))
            && self.repo.as_ref().is_none_or(|r| *r == f.repository_id)
            && self.org.as_ref().is_none_or(|o| *o == f.organization_id)
            && self.user.is_none_or(|u| f.users.contains(&u))
            && self
                .pr
                .is_none_or(|n| (is_pr_type(kind) && f.number == n) || f.prs.contains(&(n as u32)))
            && self
                .issue
                .is_none_or(|n| is_issue_type(kind) && f.number == n)
            && self.from.is_none_or(|d| e.received_at_ms >= day_start(d))
            && self.to.or(self.from).is_none_or(|d| {
                self.from.is_none() || e.received_at_ms < day_start(d + chrono::Days::new(1))
            })
    }
}

/// Removes the selected events from the packed files, from the bucket
/// and from the daily files. A wiped row keeps its place and its time
/// and loses everything else, so the sequences after it do not move.
pub async fn wipe(
    data: &Path,
    bucket: Option<(&dyn ObjectStore, &str, Option<&str>)>,
    selector: &Selector,
    dry_run: bool,
) -> Result<()> {
    if selector.is_empty() {
        bail!("a wipe needs a selector: --id, --event, --repo, --org, --user, --pr, --issue or --from");
    }
    let dir = wal::parquet_dir(data);
    let (mut wiped, mut files) = (0, 0);
    let mut days = BTreeSet::new();
    for (first, _, path) in wal::list_parquet(data)? {
        let rows = pack::read_file(&path, first)?;
        let hits: Vec<usize> = (0..rows.len())
            .filter(|i| selector.matches(&rows[*i].0))
            .collect();
        if hits.is_empty() {
            continue;
        }
        files += 1;
        wiped += hits.len();
        days.extend(hits.iter().map(|i| day_of(rows[*i].0.received_at_ms)));
        if dry_run {
            continue;
        }
        // the name of the object comes from the first row, which a wipe
        // does not change
        let key_before = archive::key_of(&path, bucket.map_or("", |b| b.1))?;
        let events: Vec<Event> = rows
            .iter()
            .enumerate()
            .map(|(i, r)| {
                if hits.contains(&i) {
                    pack::wiped(&r.0)
                } else {
                    r.0.clone()
                }
            })
            .collect();
        let written = pack::write_file(&dir, &events)?;
        if let Some((store, _, _)) = bucket {
            if archive::read_cursor(data) >= first {
                store
                    .put(&key_before, fs::read(&written)?.into())
                    .await
                    .with_context(|| format!("upload {key_before}"))?;
            }
        }
    }
    let mut waiting = 0;
    for (_, path) in wal::list_segments(data)? {
        waiting += wal::read_segment(&path)?
            .events
            .iter()
            .filter(|e| selector.matches(e))
            .count();
    }
    println!(
        "wipe: {wiped} events in {files} files{}",
        if dry_run { ", dry run" } else { "" }
    );
    if let Some((store, _, Some(daily))) = bucket {
        if !dry_run && !days.is_empty() {
            let days: Vec<NaiveDate> = days.into_iter().collect();
            compact(data, store, daily, &days, false).await?;
        }
    }
    if waiting > 0 {
        bail!("{waiting} more events are in a log segment that is not packed yet: run the wipe again in some minutes");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{rotated, sample, Writer};
    use object_store::memory::InMemory;

    async fn keys(store: &InMemory) -> Vec<String> {
        let mut keys: Vec<String> = store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    }

    fn at(n: u64, ms: i64, id: &str) -> Event {
        Event {
            received_at_ms: ms,
            id: id.into(),
            ..sample(n)
        }
    }

    #[tokio::test]
    async fn the_daily_file_has_the_events_of_the_day_once_and_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let day = NaiveDate::from_ymd_opt(2026, 12, 6).unwrap();
        let t = day_start(day);
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(at(0, t - 1, "before")).unwrap();
        w.append(at(1, t, "b")).unwrap();
        w.append(at(2, t, "a")).unwrap();
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        w.append(at(3, t + 5, "c")).unwrap();
        w.append(at(4, t + 6, "a")).unwrap();
        w.append(at(5, t + 86_400_000, "after")).unwrap();
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();

        let store = InMemory::new();
        compact(dir.path(), &store, "daily", &[day], false)
            .await
            .unwrap();
        assert_eq!(keys(&store).await, vec!["daily/2026-12-06.parquet"]);
        let body = store
            .get(&Key::from("daily/2026-12-06.parquet"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let file = dir.path().join("daily.parquet");
        fs::write(&file, &body).unwrap();
        let ids: Vec<String> = pack::read_ids(&file)
            .unwrap()
            .into_iter()
            .map(|r| r.0)
            .collect();
        assert_eq!(ids, vec!["a", "b", "c"]);

        // a day without events writes no file
        compact(
            dir.path(),
            &store,
            "daily",
            &[day - chrono::Days::new(5)],
            false,
        )
        .await
        .unwrap();
        assert_eq!(keys(&store).await.len(), 1);
    }

    #[tokio::test]
    async fn a_wipe_blanks_the_rows_and_keeps_the_sequences() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..6 {
            w.append(sample(n)).unwrap();
        }
        let seg = rotated(&mut w);
        let file = pack::pack_segment(dir.path(), &seg).unwrap().unwrap();
        let store = InMemory::new();
        let cfg = archive::Config {
            data: dir.path().to_path_buf(),
            bucket: "b".into(),
            endpoint: None,
            region: "auto".into(),
            prefix: "events".into(),
            retention_days: 0,
            metrics_listen: String::new(),
        };
        archive::pass(&cfg, &store).await.unwrap();
        let before = keys(&store).await;

        // sample(n): a pull request when n % 3 == 0, with number n % 4 + 1
        let selector = Selector {
            pr: Some(1),
            ..Default::default()
        };
        wipe(
            dir.path(),
            Some((&store, "events", Some("daily"))),
            &selector,
            true,
        )
        .await
        .unwrap();
        assert!(
            pack::read_file(&file, 1)
                .unwrap()
                .iter()
                .all(|r| !pack::is_wiped(&r.0)),
            "a dry run changes nothing"
        );

        wipe(
            dir.path(),
            Some((&store, "events", Some("daily"))),
            &selector,
            false,
        )
        .await
        .unwrap();
        let rows = pack::read_file(&file, 1).unwrap();
        let gone: Vec<u64> = rows
            .iter()
            .filter(|r| pack::is_wiped(&r.0))
            .map(|r| r.0.seq)
            .collect();
        assert_eq!(
            gone,
            vec![1],
            "only delivery-0 is a pull request with number 1"
        );
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[0].0.payload, b"{}");
        assert_eq!(rows[1].0.id, "delivery-1");

        // the object in the bucket is the new file, under the same key,
        // and the daily file of that day is written again
        let after = keys(&store).await;
        assert_eq!(
            after
                .iter()
                .filter(|k| k.starts_with("events/"))
                .collect::<Vec<_>>(),
            before.iter().collect::<Vec<_>>()
        );
        let object = store
            .get(&Key::from(before[0].as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(object.as_ref(), fs::read(&file).unwrap().as_slice());
        assert!(after.iter().any(|k| k.starts_with("daily/")));

        let none = Selector::default();
        assert!(wipe(dir.path(), None, &none, false).await.is_err());
    }

    #[tokio::test]
    async fn a_restore_brings_back_the_files_of_the_bucket() {
        let source = tempfile::tempdir().unwrap();
        let mut w = Writer::open(source.path()).unwrap();
        for n in 0..3 {
            w.append(sample(n)).unwrap();
            let seg = rotated(&mut w);
            pack::pack_segment(source.path(), &seg).unwrap();
        }
        let store = InMemory::new();
        let cfg = archive::Config {
            data: source.path().to_path_buf(),
            bucket: "b".into(),
            endpoint: None,
            region: "auto".into(),
            prefix: "events".into(),
            retention_days: 0,
            metrics_listen: String::new(),
        };
        archive::pass(&cfg, &store).await.unwrap();

        let lost = tempfile::tempdir().unwrap();
        restore(lost.path(), &store, "events", None, true)
            .await
            .unwrap();
        assert!(wal::list_parquet(lost.path()).unwrap().is_empty());
        restore(lost.path(), &store, "events", None, false)
            .await
            .unwrap();
        let files = wal::list_parquet(lost.path()).unwrap();
        assert_eq!(
            files.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
            vec![(1, 1), (2, 2), (3, 3)]
        );
        assert_eq!(archive::read_cursor(lost.path()), 3);
        // the receiver goes on after the files
        let mut w = Writer::open(lost.path()).unwrap();
        assert!(w.append(sample(9)).unwrap() > 3);
    }
}
