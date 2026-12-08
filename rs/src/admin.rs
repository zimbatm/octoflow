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
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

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

/// One of these commands at a time on a data directory: two daily files
/// of one day, or a wipe and the timer, would write over each other.
/// The lock goes when the file closes.
pub fn lock(data: &Path) -> Result<fs::File> {
    let file = lock_file(data)?;
    file.lock()?;
    Ok(file)
}

fn lock_file(data: &Path) -> Result<fs::File> {
    fs::create_dir_all(wal::state_dir(data))?;
    let path = wal::state_dir(data).join("commands.lock");
    // only to read: the file may be of another user, of the one who ran
    // a command by hand
    match fs::File::open(&path) {
        Ok(file) => Ok(file),
        Err(_) => Ok(fs::File::create(&path)?),
    }
}

/// For the backup, while it sends one file: no command changes a file
/// meanwhile. `None` when a command runs; the backup comes back later.
pub fn shared_lock(data: &Path) -> Result<Option<fs::File>> {
    let file = lock_file(data)?;
    match file.try_lock_shared() {
        Ok(()) => Ok(Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

/// One side at a time: a receiver, or a command that gives the events
/// other sequences. `waiting` is said once when the other side has it.
pub fn receiver_lock(data: &Path, waiting: &str) -> Result<fs::File> {
    fs::create_dir_all(wal::state_dir(data))?;
    let path = wal::state_dir(data).join("receiver.lock");
    let file = match fs::File::open(&path) {
        Ok(file) => file,
        Err(_) => fs::File::create(&path)?,
    };
    match file.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => {
            eprintln!("{waiting}");
            file.lock()?;
        }
        Err(fs::TryLockError::Error(e)) => return Err(e).context("lock the data directory"),
    }
    Ok(file)
}

/// The receiver holds the lock until its process ends, not until its
/// function returns: the thread that packs can still write then.
pub fn receiver_running(data: &Path) -> Result<()> {
    let lock = receiver_lock(
        data,
        "ingest: a command or another receiver works on the data directory; the start waits for it",
    )?;
    std::mem::forget(lock);
    Ok(())
}

/// For a command that must not run beside the receiver. It waits until
/// the receiver is stopped, and holds a new one back until it is done.
pub fn receiver_stopped(data: &Path) -> Result<fs::File> {
    receiver_lock(
        data,
        "the receiver runs. Stop its unit now, for example: systemctl stop octoflow-rs-ingest.service. This command waits, and systemd starts the receiver again with the next delivery.",
    )
}

fn owed_compact_path(data: &Path) -> PathBuf {
    wal::state_dir(data).join("compact.owed")
}

fn read_days(path: &Path) -> Result<BTreeSet<NaiveDate>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        // not "nothing is owed": the days would be forgotten
        Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
    };
    text.lines()
        .map(|l| NaiveDate::parse_from_str(l, "%Y-%m-%d").context("a day that is owed"))
        .collect()
}

/// Whole or not at all: a file that is cut in the middle would lose the
/// days that are in it already.
fn write_days(path: &Path, days: &BTreeSet<NaiveDate>) -> Result<()> {
    let text: String = days.iter().map(|d| format!("{d}\n")).collect();
    let tmp = path.with_extension("tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    fs::File::open(path.parent().context("a path with no directory")?)?.sync_all()?;
    Ok(())
}

/// Days whose daily file the next run of the timer writes again: an
/// import put events into them.
pub fn owe_days(data: &Path, days: impl Iterator<Item = NaiveDate>) -> Result<()> {
    let path = owed_compact_path(data);
    let mut owed = read_days(&path)?;
    owed.extend(days);
    write_days(&path, &owed)
}

/// After the daily files of `days` are written.
pub fn owed_done(data: &Path, days: &[NaiveDate]) -> Result<()> {
    let path = owed_compact_path(data);
    let mut owed = read_days(&path)?;
    if owed.is_empty() {
        return Ok(());
    }
    owed.retain(|day| !days.contains(day));
    if owed.is_empty() {
        fs::remove_file(&path)?;
        return Ok(());
    }
    write_days(&path, &owed)
}

fn daily_key(daily: &str, day: NaiveDate) -> Key {
    Key::from(format!("{daily}/{day}.parquet"))
}

/// Yesterday, the days that an import owes, and the days of the week
/// before yesterday that have no daily
/// file: a timer that missed some days catches up.
pub async fn days_to_compact(
    data: &Path,
    store: &dyn ObjectStore,
    daily: &str,
) -> Result<Vec<NaiveDate>> {
    let mut days = read_days(&owed_compact_path(data))?;
    for back in (2..=7).rev() {
        let day = chrono::Utc::now().date_naive() - chrono::Days::new(back);
        if matches!(
            store.head(&daily_key(daily, day)).await,
            Err(object_store::Error::NotFound { .. })
        ) {
            days.insert(day);
        }
    }
    days.insert(yesterday());
    // not today: its file would be a part of the day
    let today = chrono::Utc::now().date_naive();
    Ok(days.into_iter().filter(|day| *day < today).collect())
}

/// Writes `{daily}/{day}.parquet` for each day from the packed files on
/// the disk: every event received on that UTC day, sorted by time and
/// then id, each id once. A second run writes the same file. A day that
/// has no event has no file: one that is there is removed, because a
/// wipe may have taken its last event.
pub async fn compact(
    data: &Path,
    store: &dyn ObjectStore,
    daily: &str,
    days: &[NaiveDate],
    dry_run: bool,
) -> Result<()> {
    let _lock = lock(data)?;
    compact_locked(data, store, daily, days, dry_run).await
}

async fn compact_locked(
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
        let key = daily_key(daily, *day);
        let state = if dry_run {
            "dry-run"
        } else if rows == 0 {
            match store.delete(&key).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => "none",
                Err(e) => return Err(e).with_context(|| format!("remove {key}")),
            }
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
    let _lock = lock(data)?;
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
        // on the disk before it has its name: a file with the name and
        // without its rows would count as restored
        let mut file = fs::File::create(&tmp)?;
        file.write_all(&body)?;
        file.sync_all()?;
        fs::rename(&tmp, dir.join(name))?;
        fs::File::open(&dir)?.sync_all()?;
    }
    // Only into an empty directory are all files below the newest one
    // from the bucket. With files of its own, the backup finds out by
    // itself what it has to send; it may send some again.
    if !dry_run && local.is_empty() && newest > 0 {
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
            && self.from.is_none_or(|from| {
                e.received_at_ms < day_start(self.to.unwrap_or(from) + chrono::Days::new(1))
            })
    }
}

/// The days whose daily file a wipe still has to write again. It is on
/// the disk before the first file changes, so a wipe that stops in the
/// middle does not forget them: the next one starts with them.
fn owed_days_path(data: &Path) -> PathBuf {
    wal::state_dir(data).join("wipe.days")
}

fn read_owed_days(data: &Path) -> Result<BTreeSet<NaiveDate>> {
    read_days(&owed_days_path(data))
}

fn write_owed_days(data: &Path, days: &BTreeSet<NaiveDate>) -> Result<()> {
    write_days(&owed_days_path(data), days)
}

/// The matches of the selector in each log segment.
fn waiting_in_segments(data: &Path, selector: &Selector) -> Result<Vec<(PathBuf, usize)>> {
    let mut found = Vec::new();
    for (_, path) in wal::list_segments(data)? {
        let matches = match wal::read_segment(&path) {
            Ok(segment) => segment
                .events
                .iter()
                .filter(|e| selector.matches(e))
                .count(),
            // packed and removed since the listing
            Err(_) if !path.exists() => continue,
            Err(e) => return Err(e),
        };
        found.push((path, matches));
    }
    Ok(found)
}

/// Removes the selected events from the packed files, from the bucket
/// and from the daily files. A wiped row keeps its place and its time
/// and loses everything else, so the sequences after it do not move.
///
/// For each file the bucket changes first, the object and its copies,
/// and the file on the disk after it. A wipe that fails has then changed
/// nothing that a second run does not find again. The backup does not
/// send a file while a wipe runs.
///
/// It finds the events that are on the disk. For an event that only the
/// bucket still has, restore its files first.
pub async fn wipe(
    data: &Path,
    bucket: Option<(&dyn ObjectStore, &str, Option<&str>)>,
    selector: &Selector,
    dry_run: bool,
) -> Result<()> {
    if selector.is_empty() {
        bail!("a wipe needs a selector: --id, --event, --repo, --org, --user, --pr, --issue or --from");
    }
    let _lock = lock(data)?;
    // The segments before the files: a segment that is packed between
    // the two looks is then in the files. The other order would miss it.
    // The files of a prepared import are a copy from before this wipe.
    let staged = crate::import::import_dir(data);
    if !dry_run && staged.exists() {
        fs::remove_dir_all(&staged)?;
        println!("wipe: a prepared import is removed: prepare it again after the wipe");
    }
    let before = waiting_in_segments(data, selector)?;
    let dir = wal::parquet_dir(data);
    let (mut wiped, mut files) = (0, 0);
    let mut days = read_owed_days(data)?;
    // every object of the bucket by its file name: an older version
    // named the object of a file by the day it was packed, and such a
    // copy under another day must go too
    let mut objects: Option<HashMap<String, Vec<Key>>> = None;
    for (first, _, path) in wal::list_parquet(data)? {
        let rows = pack::read_file(&path, first)?;
        let hits: HashSet<usize> = (0..rows.len())
            .filter(|i| selector.matches(&rows[*i].0))
            .collect();
        if hits.is_empty() {
            continue;
        }
        files += 1;
        wiped += hits.len();
        if dry_run {
            continue;
        }
        days.extend(hits.iter().map(|i| day_of(rows[*i].0.received_at_ms)));
        write_owed_days(data, &days)?;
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
        let mut writer = pack::FileWriter::create(&dir)?;
        writer.write(&events)?;
        let (tmp, named) = writer.finish_unnamed()?.context("a file with no row")?;
        if let Some((store, prefix, _)) = bucket {
            let in_bucket = async {
                if objects.is_none() {
                    let listed: Vec<_> = store
                        .list(Some(&Key::from(prefix)))
                        .try_collect()
                        .await
                        .context("list the bucket")?;
                    let mut by_name: HashMap<String, Vec<Key>> = HashMap::new();
                    for object in listed {
                        let name = object.location.filename().unwrap_or_default().to_string();
                        by_name.entry(name).or_default().push(object.location);
                    }
                    objects = Some(by_name);
                }
                // the name of the object comes from the first row, which
                // a wipe does not change
                let key = archive::key_of(&path, prefix)?;
                store
                    .put(&key, fs::read(&tmp)?.into())
                    .await
                    .with_context(|| format!("upload {key}"))?;
                let name = named
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default();
                for copy in objects
                    .as_ref()
                    .and_then(|o| o.get(name))
                    .into_iter()
                    .flatten()
                {
                    if *copy != key {
                        store
                            .delete(copy)
                            .await
                            .with_context(|| format!("remove {copy}"))?;
                        println!("wipe: removed the copy {copy}");
                    }
                }
                anyhow::Ok(())
            };
            if let Err(e) = in_bucket.await {
                fs::remove_file(&tmp)?;
                return Err(e);
            }
        }
        fs::rename(&tmp, &named)?;
        fs::File::open(&dir)?.sync_all()?;
    }
    println!(
        "wipe: {wiped} events in {files} files{}",
        if dry_run { ", dry run" } else { "" }
    );
    if dry_run {
        return Ok(());
    }
    if let Some((store, _, Some(daily))) = bucket {
        if !days.is_empty() {
            let list: Vec<NaiveDate> = days.iter().copied().collect();
            compact_locked(data, store, daily, &list, false).await?;
        }
    }
    // every daily file is written again: nothing is owed
    match fs::remove_file(owed_days_path(data)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    // A second look at the segments: a delivery can come while the wipe
    // runs. And a segment that had a match and is gone was packed after
    // the files were listed: its file was not looked at.
    let after = waiting_in_segments(data, selector)?;
    let packed_meanwhile: usize = before
        .iter()
        .filter(|(path, _)| !after.iter().any(|(p, _)| p == path))
        .map(|(_, matches)| matches)
        .sum();
    let waiting = packed_meanwhile + after.iter().map(|(_, matches)| matches).sum::<usize>();
    if waiting > 0 {
        bail!("{waiting} more events were in a log segment during the wipe: run the wipe again in some minutes");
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

    fn archive_cfg(data: &Path) -> archive::Config {
        archive::Config {
            data: data.to_path_buf(),
            bucket: "b".into(),
            endpoint: None,
            region: "auto".into(),
            prefix: "events".into(),
            retention_days: 0,
            metrics_listen: String::new(),
        }
    }

    /// A bucket that refuses every write: a directory that is read-only.
    fn refusing() -> (tempfile::TempDir, object_store::local::LocalFileSystem) {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o555)).unwrap();
        let store = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        (dir, store)
    }

    #[tokio::test]
    async fn a_wipe_that_cannot_reach_the_bucket_changes_nothing_and_a_second_one_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..6 {
            w.append(sample(n)).unwrap();
        }
        let seg = rotated(&mut w);
        let file = pack::pack_segment(dir.path(), &seg).unwrap().unwrap();
        let store = InMemory::new();
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        let selector = Selector {
            pr: Some(1),
            ..Default::default()
        };

        let (_keep, down) = refusing();
        let failed = wipe(
            dir.path(),
            Some((&down, "events", Some("daily"))),
            &selector,
            false,
        )
        .await;
        assert!(failed.is_err());
        // the event is still there, so the next run finds it again
        assert!(pack::read_file(&file, 1)
            .unwrap()
            .iter()
            .all(|r| !pack::is_wiped(&r.0)));
        assert!(
            wal::list_parquet(dir.path()).unwrap().len() == 1,
            "no half file is left"
        );

        wipe(
            dir.path(),
            Some((&store, "events", Some("daily"))),
            &selector,
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            pack::read_file(&file, 1)
                .unwrap()
                .iter()
                .filter(|r| pack::is_wiped(&r.0))
                .count(),
            1
        );
        assert!(read_owed_days(dir.path()).unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_wipe_of_the_last_event_of_a_day_removes_its_daily_file_and_old_copies() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let seg = rotated(&mut w);
        let file = pack::pack_segment(dir.path(), &seg).unwrap().unwrap();
        let store = InMemory::new();
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        let day = day_of(sample(0).received_at_ms);
        compact(dir.path(), &store, "daily", &[day], false)
            .await
            .unwrap();
        // a copy of the file under another day, as an older version named it
        let name = file.file_name().unwrap().to_str().unwrap();
        let copy = Key::from(format!("events/2026/12/01/{name}"));
        store
            .put(&copy, fs::read(&file).unwrap().into())
            .await
            .unwrap();
        assert_eq!(keys(&store).await.len(), 3);

        let selector = Selector {
            ids: vec!["delivery-0".into()],
            ..Default::default()
        };
        wipe(
            dir.path(),
            Some((&store, "events", Some("daily"))),
            &selector,
            false,
        )
        .await
        .unwrap();
        let left = keys(&store).await;
        assert_eq!(left.len(), 1, "{left:?}");
        assert!(left[0].starts_with("events/2026/11/30/"), "{left:?}");
    }

    #[tokio::test]
    async fn the_backup_sends_no_file_while_a_command_runs() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        let store = InMemory::new();

        let command = lock(dir.path()).unwrap();
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        assert!(keys(&store).await.is_empty());
        assert_eq!(archive::read_cursor(dir.path()), 0);

        drop(command);
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        assert_eq!(keys(&store).await.len(), 1);
        assert_eq!(archive::read_cursor(dir.path()), 1);
    }
    #[tokio::test]
    async fn a_restore_beside_local_files_leaves_the_position_of_the_backup() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        drop(w);
        for (_, segment) in wal::list_segments(dir.path()).unwrap() {
            fs::remove_file(segment).unwrap();
        }
        // a restore into a directory that has a file of its own leaves the
        // position of the backup alone: that file is not in the bucket
        let store = InMemory::new();
        restore(dir.path(), &store, "events", None, false)
            .await
            .unwrap();
        assert_eq!(archive::read_cursor(dir.path()), 0);
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        assert_eq!(archive::read_cursor(dir.path()), 1);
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
