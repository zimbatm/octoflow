//! The history of an archive in front of the events of a data directory.
//!
//! A sequence is the place of an event in time, and the first event of a
//! data directory has sequence 1: there is no room before it. So the
//! import gives the history the sequences 1 to N and moves every event
//! that is there N places up. A file has its sequences in its name, so
//! that move is a new name for each file.
//!
//! Two steps. `prepare` reads the archive and writes the files of the
//! history beside the data, while the receiver runs: it takes minutes.
//! `apply` puts them in place while the receiver is stopped: it takes
//! less than a second, and systemd holds the deliveries meanwhile.
//!
//! `apply` builds the directory of the packed files anew, with hard
//! links, and gives it the place of the old one in one step. The file
//! `.import` in a directory says that it is the new one: a second run
//! reads from it how far the first one came, and from nothing else.
//!
//! The bucket is the work of the backup. `apply` sets its position to
//! the start and leaves `state/import.cleanup`. The backup sends every
//! file under its new name and, when it has sent them all, removes every
//! packed file of the bucket that the disk does not have.

use crate::event::Event;
use crate::{admin, archive, pack, wal};
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use object_store::path::Path as Key;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Events in one file of the history.
const FILE_EVENTS: usize = 4096;
/// The archive and the data directory took the first events of the
/// directory at the same time, each with its own clock. An event of the
/// archive from before the first one of the directory can be in the
/// directory too: the ids of this long a time are compared.
const OVERLAP_MS: i64 = 10 * 60 * 1000;
/// A wipe after `prepare` does not reach the prepared files, so they are
/// not good for long.
const READY_FOR: Duration = Duration::from_secs(24 * 3600);

pub fn import_dir(data: &Path) -> PathBuf {
    data.join("import")
}

fn repack_dir(data: &Path) -> PathBuf {
    import_dir(data).join("repack")
}

fn ready_path(data: &Path) -> PathBuf {
    import_dir(data).join("ready")
}

/// Where `apply` builds the directory of the packed files. The receiver
/// does not start while it is there.
pub fn new_dir(data: &Path) -> PathBuf {
    data.join("parquet.new")
}

fn marker(dir: &Path) -> PathBuf {
    dir.join(".import")
}

/// The request to the backup to make the bucket as the disk.
pub fn cleanup_path(data: &Path) -> PathBuf {
    wal::state_dir(data).join("import.cleanup")
}

fn sync_dir(dir: &Path) -> Result<()> {
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn write_whole(path: &Path, text: &str) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    sync_dir(path.parent().context("a path with no directory")?)
}

/// The owner of the data, for what a command that root runs leaves
/// where a unit of another user must read and write.
#[derive(Clone, Copy)]
struct Owner(u32, u32);

impl Owner {
    fn of(path: &Path) -> Result<Self> {
        let meta = fs::metadata(path)?;
        Ok(Self(meta.uid(), meta.gid()))
    }

    /// With the owner, the mode that root made a file with does not
    /// matter: the owner reads and writes its own files.
    fn take(self, path: &Path) -> Result<()> {
        let meta = fs::symlink_metadata(path)?;
        if (meta.uid(), meta.gid()) != (self.0, self.1) {
            std::os::unix::fs::chown(path, Some(self.0), Some(self.1))
                .with_context(|| format!("give {} its owner", path.display()))?;
        }
        if meta.is_dir() {
            for entry in fs::read_dir(path)? {
                self.take(&entry?.path())?;
            }
        }
        Ok(())
    }
}

/// The time of the first event of the data directory, and the ids of
/// its first minutes, from the packed files and the log. `None` for a
/// directory with no event.
fn first_events(data: &Path) -> Result<Option<(i64, HashSet<String>)>> {
    let files = wal::list_parquet(data)?;
    let Some(first) = files.first() else {
        if !wal::list_segments(data)?.is_empty() {
            bail!("the data directory has no packed file yet: run the import after the first one, five minutes after the receiver started");
        }
        return Ok(None);
    };
    let start = pack::read_ids(&first.2)?
        .first()
        .map(|row| row.1)
        .context("a packed file with no row")?;
    let mut ids = HashSet::new();
    let mut past = false;
    for (_, _, path) in &files {
        let rows = pack::read_ids(path)?;
        if rows.first().is_none_or(|row| row.1 > start + OVERLAP_MS) {
            past = true;
            break;
        }
        ids.extend(rows.into_iter().map(|row| row.0));
    }
    if !past {
        // a young directory: its first minutes reach into the log
        for (_, segment) in wal::list_segments(data)? {
            ids.extend(
                wal::read_segment(&segment)?
                    .events
                    .into_iter()
                    .map(|e| e.id),
            );
        }
    }
    Ok(Some((start, ids)))
}

struct History {
    dir: PathBuf,
    writer: Option<pack::FileWriter>,
    part: Vec<Event>,
    in_file: usize,
    events: u64,
    first_ts: i64,
    last_ts: i64,
    /// the ids of the last two spans of `OVERLAP_MS`: one day of the
    /// archive has each id once, two days can share one at midnight
    recent: [HashSet<String>; 2],
    span: i64,
    twice: u64,
}

impl History {
    fn add(&mut self, mut event: Event) -> Result<()> {
        if event.received_at_ms < self.last_ts {
            bail!(
                "the archive is not in the order of time at delivery {}: give the files oldest first",
                event.id
            );
        }
        let span = event.received_at_ms.div_euclid(OVERLAP_MS);
        if span != self.span {
            let old = std::mem::take(&mut self.recent[0]);
            self.recent[1] = if span == self.span + 1 {
                old
            } else {
                HashSet::new()
            };
            self.span = span;
        }
        if self.recent.iter().any(|ids| ids.contains(&event.id)) {
            self.twice += 1;
            return Ok(());
        }
        self.recent[0].insert(event.id.clone());
        if self.events == 0 {
            self.first_ts = event.received_at_ms;
        }
        self.last_ts = event.received_at_ms;
        self.events += 1;
        event.seq = self.events;
        self.part.push(event);
        self.in_file += 1;
        if self.part.len() >= 256 {
            self.flush()?;
        }
        if self.in_file >= FILE_EVENTS {
            self.close()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.part.is_empty() {
            return Ok(());
        }
        if self.writer.is_none() {
            self.writer = Some(pack::FileWriter::create(&self.dir)?);
        }
        self.writer.as_mut().expect("just made").write(&self.part)?;
        self.part.clear();
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.flush()?;
        self.in_file = 0;
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        let Some(path) = writer.finish()? else {
            return Ok(());
        };
        // The backup removes a file by its age. The age of this one is
        // that of its events, not that of the import.
        let at = SystemTime::UNIX_EPOCH + Duration::from_millis(self.last_ts.max(0) as u64);
        fs::File::options()
            .write(true)
            .open(&path)?
            .set_modified(at)?;
        Ok(())
    }
}

fn day_of(ms: i64) -> NaiveDate {
    chrono::DateTime::from_timestamp_millis(ms)
        .unwrap_or_default()
        .date_naive()
}

/// Writes the files of the history into `import/`, with the sequences
/// from 1. The source is the daily files of `daily` in the bucket, from
/// `from` to the day of the first event of the directory, or `files`,
/// oldest first. The receiver may run.
pub async fn prepare(
    data: &Path,
    bucket: Option<(&dyn ObjectStore, &str)>,
    files: &[PathBuf],
    from: Option<NaiveDate>,
) -> Result<()> {
    let owner = Owner::of(&wal::parquet_dir(data)).ok();
    fs::create_dir_all(wal::parquet_dir(data))?;
    fs::create_dir_all(wal::wal_dir(data))?;
    let _lock = admin::lock(data)?;
    let dir = import_dir(data);
    // first what says that the directory is whole
    match fs::remove_file(ready_path(data)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    if dir.exists() {
        sync_dir(&dir)?;
        fs::remove_dir_all(&dir)?;
    }
    let first = first_events(data)?;
    let (until, there) = first.unwrap_or((i64::MAX, HashSet::new()));
    fs::create_dir(&dir)?;

    // A file of the directory from a version before the columns of the
    // routes is written again, under its own name: the payloads have
    // what the columns need. `apply` takes it for the old one.
    let again = repack_dir(data);
    fs::create_dir(&again)?;
    let mut repacked = 0;
    for (first, _, path) in wal::list_parquet(data)? {
        if pack::has_route_columns(&path)? {
            continue;
        }
        let mut writer = pack::FileWriter::create(&again)?;
        let mut part: Vec<Event> = Vec::new();
        pack::scan(&path, None, &mut |row, mut event, _| {
            event.seq = first + row as u64;
            part.push(event);
            if part.len() >= 256 {
                writer.write(&part)?;
                part.clear();
            }
            Ok(())
        })?;
        writer.write(&part)?;
        let Some(new) = writer.finish()? else {
            continue;
        };
        // the same age, for the backup, and the sign for `apply` that
        // the old file did not change after this
        let age = fs::metadata(&path)?.modified()?;
        fs::File::options()
            .write(true)
            .open(&new)?
            .set_modified(age)?;
        repacked += 1;
    }
    sync_dir(&again)?;
    if repacked > 0 {
        println!("import: {repacked} files of the directory get the columns of the user and pull request routes");
    }

    let mut history = History {
        dir: dir.clone(),
        writer: None,
        part: Vec::new(),
        in_file: 0,
        events: 0,
        first_ts: 0,
        last_ts: i64::MIN,
        recent: [HashSet::new(), HashSet::new()],
        span: i64::MIN,
        twice: 0,
    };
    let (mut read, mut later, mut twice, mut absent) = (0u64, 0u64, 0u64, 0u64);
    let mut take = |path: &Path, history: &mut History| -> Result<()> {
        let before = history.events;
        pack::scan(path, None, &mut |_, event, _| {
            read += 1;
            if pack::is_wiped(&event) {
            } else if there.contains(&event.id) {
                twice += 1;
            } else if event.received_at_ms > until {
                later += 1;
                if event.received_at_ms <= until + OVERLAP_MS {
                    absent += 1;
                }
            } else {
                history.add(event)?;
            }
            Ok(())
        })
        .with_context(|| format!("read {}", path.display()))?;
        println!(
            "import: {}: {} events",
            path.file_name().unwrap_or_default().to_string_lossy(),
            history.events - before
        );
        Ok(())
    };

    for file in files {
        take(file, &mut history)?;
    }
    if let Some((store, daily)) = bucket.filter(|_| files.is_empty()) {
        let last = if until == i64::MAX {
            chrono::Utc::now().date_naive()
        } else {
            day_of(until)
        };
        let from = from.unwrap_or(last - chrono::Days::new(30));
        if from > last {
            bail!("--from {from} is after {last}, the day of the first event of the directory");
        }
        let (mut found, mut missing) = (false, Vec::new());
        for day in from.iter_days().take_while(|day| *day <= last) {
            let key = Key::from(format!("{daily}/{day}.parquet"));
            let body = match store.get(&key).await {
                Ok(object) => object.bytes().await?,
                Err(object_store::Error::NotFound { .. }) => {
                    println!("import: {key}: not in the bucket");
                    if found {
                        missing.push(day.to_string());
                    }
                    continue;
                }
                Err(e) => return Err(e).with_context(|| format!("download {key}")),
            };
            // a day that is not there after one that is: a hole
            if !missing.is_empty() {
                break;
            }
            found = true;
            let local = dir.join(format!(".source-{day}.parquet"));
            fs::write(&local, &body)?;
            drop(body);
            let taken = take(&local, &mut history);
            fs::remove_file(&local)?;
            taken?;
        }
        if !found {
            bail!("no daily file from {from} to {last} under {daily}/ in the bucket: is the prefix of the archive right?");
        }
        if !missing.is_empty() {
            bail!("the archive has no daily file for {}: the history would have a hole. The file of a day is written after the day is over", missing.join(", "));
        }
    }
    history.close()?;
    twice += history.twice;
    if let Some(owner) = owner {
        owner.take(&dir)?;
    }
    sync_dir(&dir)?;

    // last, and whole: `apply` trusts the directory only with it
    write_whole(
        &ready_path(data),
        &format!(
            "{until} {} {} {}\n",
            history.events, history.first_ts, history.last_ts
        ),
    )?;
    if let Some(owner) = owner {
        owner.take(&ready_path(data))?;
    }
    println!(
        "import: {} events are ready, of {read} read; {later} are from the time that the directory has, {twice} are there already or twice in the archive",
        history.events
    );
    if absent > 0 {
        println!("import: {absent} events of the archive from the first 10 minutes of the directory are not in the directory; they are not imported");
    }
    println!("import: no event has moved. Run the import with --apply in the next 24 hours to put them in place.");
    Ok(())
}

/// The two directories change places in one step.
fn exchange(a: &Path, b: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let a = std::ffi::CString::new(a.as_os_str().as_bytes())?;
    let b = std::ffi::CString::new(b.as_os_str().as_bytes())?;
    // SAFETY: both pointers are C strings that live through the call.
    let done = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            a.as_ptr(),
            libc::AT_FDCWD,
            b.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if done == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Puts the prepared history in front of the events of the directory.
/// It waits until the receiver is stopped, and the receiver waits for
/// it: stop the unit of the receiver, and systemd starts it again with
/// the next delivery.
pub fn apply(data: &Path) -> Result<()> {
    apply_on(data, true)
}

fn apply_on(data: &Path, can_exchange: bool) -> Result<()> {
    let parquet = wal::parquet_dir(data);
    let new = new_dir(data);
    let aside = import_dir(data).join("old-parquet");
    let _lock = admin::lock(data)?;

    if !marker(&parquet).exists() {
        let stopped = admin::receiver_stopped(data)?;
        if !parquet.exists() && marker(&new).exists() {
            // a file system that cannot exchange, and a first run that
            // stopped between its two renames
            fs::rename(&new, &parquet)?;
            sync_dir(data)?;
        } else if !build_and_swap(data, can_exchange, &aside)? {
            return Ok(());
        }
        drop(stopped);
    }

    // The new directory is in place and the receiver may run. What is
    // left is not in its way, but for `parquet.new`, which it refuses.
    for left in [&new, &import_dir(data)] {
        if left.exists() {
            fs::remove_dir_all(left)?;
        }
    }
    fs::remove_file(marker(&parquet))?;
    sync_dir(&parquet)?;
    sync_dir(data)?;
    println!("import: done. The readers start again by themselves; the backup sends every file under its new name.");
    Ok(())
}

/// False when there is nothing to import.
fn build_and_swap(data: &Path, can_exchange: bool, aside: &Path) -> Result<bool> {
    let parquet = wal::parquet_dir(data);
    let new = new_dir(data);
    let ready = ready_path(data);
    let text = fs::read_to_string(&ready)
        .context("no prepared import: run the import without --apply first")?;
    let age = fs::metadata(&ready)?
        .modified()?
        .elapsed()
        .unwrap_or_default();
    if age > READY_FOR {
        bail!("the import was prepared more than 24 hours ago: an event that was wiped since then would come back. Prepare it again");
    }
    let numbers: Vec<i64> = text
        .split_whitespace()
        .map(|n| n.parse())
        .collect::<Result<_, _>>()
        .context("the import directory is damaged: prepare it again")?;
    let [until, count, first_ts, last_ts] = numbers[..] else {
        bail!("the import directory is damaged: prepare it again");
    };
    let count = count as u64;

    // every file of the history, with no hole
    let mut history: Vec<(u64, u64, PathBuf)> = Vec::new();
    for entry in fs::read_dir(import_dir(data))? {
        let path = entry?.path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if let Some((first, last)) = wal::parse_parquet_name(&name) {
            history.push((first, last, path.clone()));
        }
    }
    history.sort();
    let mut next = 1;
    for (first, last, _) in &history {
        if *first != next || last < first {
            bail!("the import directory is damaged at sequence {next}: prepare it again");
        }
        next = last + 1;
    }
    if next != count + 1 {
        bail!(
            "the import directory has {} of {count} events: prepare it again",
            next - 1
        );
    }
    let repacked = fs::read_dir(repack_dir(data)).is_ok_and(|mut dir| dir.next().is_some());
    if count == 0 && !repacked {
        // every file would keep its name, and the backup would send
        // them all again for nothing
        fs::remove_dir_all(import_dir(data))?;
        println!("import: the archive has no event from before the first one of the directory; nothing changed");
        return Ok(false);
    }

    let owner = Owner::of(&parquet)?;
    // The log goes into packed files: a record has its sequence in it,
    // a file has it in its name only. A segment with no record, after
    // sequences that a start left out, says where the receiver goes on.
    let mut reserved = false;
    for (first, segment) in wal::list_segments(data)? {
        if pack::pack_segment(data, &segment)?.is_none() {
            let end = wal::list_parquet(data)?.last().map_or(0, |file| file.1);
            reserved |= first > end + 1;
        }
        if segment.with_extension("damaged").exists() {
            bail!(
                "a log segment is damaged: {}. Move it away and run the import again",
                segment.display()
            );
        }
    }
    let files = wal::list_parquet(data)?;
    let now = first_events(data)?.map_or(i64::MAX, |first| first.0);
    if now != until {
        bail!("the first event of the data directory is not the one that the import was prepared for: prepare it again");
    }

    if new.exists() {
        fs::remove_dir_all(&new)?;
    }
    fs::create_dir(&new)?;
    for (first, last, path) in &files {
        let name = wal::parquet_name(first + count, last + count);
        // the file with all columns, if `prepare` wrote one and a wipe
        // did not change the old one since
        let again = repack_dir(data).join(path.file_name().unwrap_or_default());
        let same_age = |a: &Path, b: &Path| -> Result<bool> {
            Ok(fs::metadata(a)?.modified()? == fs::metadata(b)?.modified()?)
        };
        let source = if again.exists() && same_age(&again, path)? {
            &again
        } else {
            path
        };
        fs::hard_link(source, new.join(name))?;
    }
    for (_, _, path) in &history {
        fs::hard_link(path, new.join(path.file_name().unwrap_or_default()))?;
    }
    fs::write(marker(&new), &text)?;
    owner.take(&new)?;
    for entry in fs::read_dir(&new)? {
        fs::File::open(entry?.path())?.sync_all()?;
    }
    sync_dir(&new)?;

    // All of this is right before the swap and after it, and a second
    // run writes it again.
    if count > 0 {
        // the days that the history is in get a daily file again
        let days = day_of(first_ts)
            .iter_days()
            .take_while(|day| *day <= day_of(last_ts));
        admin::owe_days(data, days)?;
    }
    write_whole(&cleanup_path(data), &format!("{count}\n"))?;
    archive::write_cursor(data, 0)?;
    if files.is_empty() {
        // No receiver ever wrote here, so no record can be lost: the
        // first start must not leave sequences out as after a crash.
        wal::mark_clean(data)?;
    } else if reserved {
        // the receiver leaves sequences out again, as it had
        wal::mark_unclean(data)?;
    }
    owner.take(&wal::state_dir(data))?;
    owner.take(&wal::wal_dir(data))?;

    if can_exchange && exchange(&parquet, &new).is_ok() {
        // `parquet.new` has the old files now; out of the way of the
        // receiver before it may start
        fs::rename(&new, aside)?;
    } else {
        fs::rename(&parquet, aside)?;
        fs::rename(&new, &parquet)?;
    }
    sync_dir(data)?;
    println!(
        "import: {count} events of the history in {} files are in place; {} files moved {count} sequences up",
        history.len(),
        files.len()
    );
    Ok(true)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::extract;
    use crate::store::Store;
    use crate::wal::{rotated, sample, Writer};
    use futures_util::TryStreamExt;
    use object_store::memory::InMemory;

    /// A daily file as the archive has them: the columns of the Go
    /// services, no sequence.
    fn daily(dir: &Path, name: &str, events: Vec<Event>) -> PathBuf {
        let path = dir.join(name);
        let mut writer = pack::DailyWriter::create(&path).unwrap();
        let rows: Vec<_> = events
            .into_iter()
            .map(|e| {
                let f = extract(&e.event, &e.payload).unwrap_or_default();
                (e, f)
            })
            .collect();
        writer.group(&rows).unwrap();
        writer.finish().unwrap();
        path
    }

    /// A data directory that took the deliveries `from..to`, in two
    /// packed files and a log segment.
    fn directory(dir: &Path, from: u64, to: u64) {
        let mut w = Writer::open(dir).unwrap();
        let third = (to - from) / 3;
        for (a, b) in [(from, from + third), (from + third, from + 2 * third)] {
            for n in a..b {
                w.append(sample(n)).unwrap();
            }
            let segment = rotated(&mut w);
            pack::pack_segment(dir, &segment).unwrap();
        }
        for n in from + 2 * third..to {
            w.append(sample(n)).unwrap();
        }
        w.close().unwrap();
    }

    /// Every event of the packed files, and no hole in the sequences.
    fn all(data: &Path) -> Vec<(Event, crate::event::Fields)> {
        let mut out = Vec::new();
        let mut next = 1;
        for (first, last, path) in wal::list_parquet(data).unwrap() {
            assert_eq!(
                first,
                next,
                "a hole or an overlap before {}",
                path.display()
            );
            let rows = pack::read_file(&path, first).unwrap();
            assert_eq!(rows.len() as u64, last - first + 1);
            next = last + 1;
            out.extend(rows);
        }
        out
    }

    fn ids(data: &Path) -> Vec<String> {
        all(data).into_iter().map(|e| e.0.id).collect()
    }

    fn deliveries(range: std::ops::Range<u64>) -> Vec<String> {
        range.map(|n| format!("delivery-{n}")).collect()
    }

    async fn keys(store: &dyn ObjectStore) -> Vec<String> {
        let mut keys: Vec<String> = store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    }

    fn backup(data: &Path, retention_days: u64) -> archive::Config {
        archive::Config {
            data: data.to_path_buf(),
            bucket: "b".into(),
            endpoint: None,
            region: "auto".into(),
            prefix: "events".into(),
            retention_days,
            metrics_listen: String::new(),
        }
    }

    /// What a host that lost its disk gets back from the bucket.
    async fn restored(store: &dyn ObjectStore) -> Vec<String> {
        let fresh = tempfile::tempdir().unwrap();
        admin::restore(fresh.path(), store, "events", None, false)
            .await
            .unwrap();
        ids(fresh.path())
    }

    #[tokio::test]
    async fn the_history_goes_in_front_and_the_events_move_up() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 50, 80);
        let store = InMemory::new();
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        let sent_before = keys(&store).await;
        assert_eq!(sent_before.len(), 2);
        // in the bucket also: a packed file that the disk has no more,
        // and a file of another kind under the same prefix
        let gone = "events/2026/11/29/00000000000000000001-00000000000000000003.parquet";
        let other = "events/2026/11/29/1796000000000000000.parquet";
        for key in [gone, other] {
            store.put(&Key::from(key), "x".into()).await.unwrap();
        }

        // The archive has the 50 deliveries before, and more: the first
        // one of the directory and one that is still in its log, both
        // under an earlier time of its own clock, and those after it.
        let early = |n: u64| {
            let mut event = sample(n);
            event.received_at_ms = sample(49).received_at_ms;
            event
        };
        let mut archive_events: Vec<Event> = (0..50).map(sample).collect();
        archive_events.extend([early(50), early(75)]);
        archive_events.extend((51..60).map(sample));
        let file = daily(source.path(), "2026-11-29.parquet", archive_events);

        prepare(dir.path(), None, &[file], None).await.unwrap();
        // nothing moved yet
        assert_eq!(wal::list_parquet(dir.path()).unwrap()[0].0, 1);
        assert_eq!(all(dir.path()).len(), 20);

        apply(dir.path()).unwrap();

        let events = all(dir.path());
        let got: Vec<String> = events.iter().map(|e| e.0.id.clone()).collect();
        assert_eq!(
            got,
            deliveries(0..80),
            "each delivery once, in the order of time"
        );
        assert!(events
            .windows(2)
            .all(|w| w[0].0.received_at_ms <= w[1].0.received_at_ms));
        // the history has the columns that the archive does not have
        for (e, f) in &events[..50] {
            assert_eq!(f, &extract(&e.event, &e.payload).unwrap());
            assert_eq!(f.number > 0, e.event == "pull_request");
        }
        for left in ["import", "parquet.old", "parquet.new", "parquet/.import"] {
            assert!(!dir.path().join(left).exists(), "{left} is left");
        }

        // the bucket is the work of the backup: it sends every file under
        // its new name, then removes what has an old one
        assert_eq!(keys(&store).await.len(), 4);
        assert_eq!(archive::read_cursor(dir.path()), 0);
        assert!(cleanup_path(dir.path()).exists());
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        assert!(!cleanup_path(dir.path()).exists());
        let sent = keys(&store).await;
        assert_eq!(sent.len(), wal::list_parquet(dir.path()).unwrap().len() + 1);
        assert!(
            sent.contains(&other.to_string()),
            "a file of another kind was removed"
        );
        assert!(!sent.contains(&gone.to_string()));
        store.delete(&Key::from(other)).await.unwrap();
        assert_eq!(restored(&store).await, deliveries(0..80));

        // the day of the history gets its daily file again
        let owed = admin::days_to_compact(dir.path(), &store, "daily")
            .await
            .unwrap();
        let day = day_of(sample(0).received_at_ms);
        assert!(owed.contains(&day), "{owed:?}");
        admin::owed_done(dir.path(), &owed).unwrap();
        let owed = admin::days_to_compact(dir.path(), &store, "daily")
            .await
            .unwrap();
        assert!(!owed.contains(&day));

        // the receiver goes on after the last event, with no jump, and a
        // reader has all of it
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.append(sample(80)).unwrap(), 81);
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        assert_eq!(store.head(), 81);
        let got = store.fetch(&[1, 50, 51, 81], true).unwrap();
        let got: Vec<&str> = got.iter().map(|e| e.0.id.as_str()).collect();
        assert_eq!(
            got,
            ["delivery-0", "delivery-49", "delivery-50", "delivery-80"]
        );
    }

    #[tokio::test]
    async fn a_new_name_that_an_old_object_had_keeps_the_new_file() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        // files 1-2 and 3-4, and 2 events of history: the new files are
        // 1-2, 3-4 and 5-6, and two of those names are in the bucket
        directory(dir.path(), 50, 56);
        let store = InMemory::new();
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        let file = daily(source.path(), "day.parquet", (48..50).map(sample).collect());
        prepare(dir.path(), None, &[file], None).await.unwrap();
        apply(dir.path()).unwrap();
        assert_eq!(ids(dir.path()), deliveries(48..56));

        // a backup that fails in the middle, and one that finishes
        let (_keep, down) = {
            use std::os::unix::fs::PermissionsExt;
            let dir = tempfile::tempdir().unwrap();
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o555)).unwrap();
            let store = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
            (dir, store)
        };
        assert!(archive::pass(&backup(dir.path(), 0), &down).await.is_err());
        assert!(cleanup_path(dir.path()).exists());
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        assert_eq!(keys(&store).await.len(), 4);
        assert_eq!(restored(&store).await, deliveries(48..56));
    }

    #[tokio::test]
    async fn no_file_leaves_the_disk_before_the_bucket_is_as_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 50, 56);
        let store = InMemory::new();
        let file = daily(source.path(), "day.parquet", (0..10).map(sample).collect());
        prepare(dir.path(), None, &[file], None).await.unwrap();
        apply(dir.path()).unwrap();
        let files = wal::list_parquet(dir.path()).unwrap().len();

        // the file of the history is as old as its events: older than
        // the day that the backup keeps
        archive::pass(&backup(dir.path(), 1), &store).await.unwrap();
        assert_eq!(wal::list_parquet(dir.path()).unwrap().len(), files);
        assert_eq!(keys(&store).await.len(), files);
        archive::pass(&backup(dir.path(), 1), &store).await.unwrap();
        assert_eq!(wal::list_parquet(dir.path()).unwrap().len(), files - 1);
        assert_eq!(keys(&store).await.len(), files, "the bucket keeps it");
    }

    #[tokio::test]
    async fn a_file_of_the_first_version_gets_the_columns_of_the_routes() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        fs::create_dir_all(wal::parquet_dir(dir.path())).unwrap();
        fs::create_dir_all(wal::wal_dir(dir.path())).unwrap();
        // as the first version packed it: without those columns
        let old = daily(
            &wal::parquet_dir(dir.path()),
            &wal::parquet_name(1, 6),
            (50..56).map(sample).collect(),
        );
        assert!(!pack::has_route_columns(&old).unwrap());
        let age = SystemTime::UNIX_EPOCH + Duration::from_secs(1_796_000_000);
        fs::File::options()
            .write(true)
            .open(&old)
            .unwrap()
            .set_modified(age)
            .unwrap();
        wal::mark_clean(dir.path()).unwrap();

        let file = daily(source.path(), "day.parquet", (0..10).map(sample).collect());
        prepare(dir.path(), None, &[file], None).await.unwrap();
        apply(dir.path()).unwrap();

        let files = wal::list_parquet(dir.path()).unwrap();
        assert_eq!(files.len(), 2);
        for (_, _, path) in &files {
            assert!(pack::has_route_columns(path).unwrap(), "{}", path.display());
        }
        // the same events at their new places, with their users, and the
        // file has the age that it had
        let moved = pack::read_file(&files[1].2, files[1].0).unwrap();
        assert_eq!((files[1].0, files[1].1), (11, 16));
        for ((e, f), n) in moved.iter().zip(50..56) {
            assert_eq!(e.id, format!("delivery-{n}"));
            assert_eq!(f.users, extract(&e.event, &e.payload).unwrap().users);
            assert!(!f.users.is_empty());
        }
        assert_eq!(fs::metadata(&files[1].2).unwrap().modified().unwrap(), age);
    }

    #[tokio::test]
    async fn an_import_into_a_directory_with_no_event_takes_all() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        // two days of the archive, which share a delivery at midnight
        let a = daily(source.path(), "a.parquet", (0..5000).map(sample).collect());
        let b = daily(
            source.path(),
            "b.parquet",
            (4999..9000).map(sample).collect(),
        );
        prepare(dir.path(), None, &[a, b], None).await.unwrap();
        apply(dir.path()).unwrap();
        assert_eq!(ids(dir.path()), deliveries(0..9000));
        assert_eq!(wal::list_parquet(dir.path()).unwrap().len(), 3);
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.append(sample(9000)).unwrap(), 9001);
    }

    #[tokio::test]
    async fn an_archive_with_nothing_older_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 50, 56);
        let store = InMemory::new();
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        let (sent, cursor) = (keys(&store).await, archive::read_cursor(dir.path()));
        // only events that the directory has, or later ones
        let file = daily(source.path(), "day.parquet", (50..70).map(sample).collect());
        prepare(dir.path(), None, &[file], None).await.unwrap();
        apply(dir.path()).unwrap();
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        assert_eq!(keys(&store).await, sent);
        assert_eq!(archive::read_cursor(dir.path()), cursor);
        assert_eq!(
            wal::list_segments(dir.path()).unwrap().len(),
            1,
            "the log is as it was"
        );
        assert!(!dir.path().join("import").exists());
    }

    #[tokio::test]
    async fn a_prepared_import_that_is_not_whole_or_not_fresh_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 50, 56);

        // not in the order of time
        let late = daily(source.path(), "b.parquet", (20..30).map(sample).collect());
        let early = daily(source.path(), "a.parquet", (0..10).map(sample).collect());
        assert!(prepare(dir.path(), None, &[late, early.clone()], None)
            .await
            .is_err());
        assert!(apply(dir.path()).is_err());

        // a file of the history is gone
        let more = daily(source.path(), "c.parquet", (10..5000).map(sample).collect());
        prepare(dir.path(), None, &[early.clone(), more], None)
            .await
            .unwrap();
        fs::remove_file(import_dir(dir.path()).join(wal::parquet_name(1, 50))).unwrap();
        assert!(apply(dir.path()).is_err());

        // prepared more than a day ago
        prepare(dir.path(), None, std::slice::from_ref(&early), None)
            .await
            .unwrap();
        let old = SystemTime::now() - Duration::from_secs(25 * 3600);
        fs::File::options()
            .write(true)
            .open(ready_path(dir.path()))
            .unwrap()
            .set_modified(old)
            .unwrap();
        assert!(apply(dir.path()).is_err());

        // a wipe since then: its events would come back
        prepare(dir.path(), None, &[early], None).await.unwrap();
        let selector = admin::Selector {
            ids: vec!["delivery-50".into()],
            ..Default::default()
        };
        admin::wipe(dir.path(), None, &selector, false)
            .await
            .unwrap();
        assert!(apply(dir.path()).is_err());

        // each time nothing moved
        assert_eq!(wal::list_parquet(dir.path()).unwrap()[0].0, 1);
        assert_eq!(all(dir.path()).len(), 4);
        assert!(!new_dir(dir.path()).exists());
    }

    #[tokio::test]
    async fn an_apply_that_stopped_is_finished_by_a_second_one() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 50, 56);
        let file = daily(source.path(), "day.parquet", (40..50).map(sample).collect());
        prepare(dir.path(), None, &[file], None).await.unwrap();
        // on a file system that cannot exchange two directories
        apply_on(dir.path(), false).unwrap();
        assert_eq!(ids(dir.path()), deliveries(40..56));

        // as a first run leaves it that stopped between its two renames:
        // the new directory is built, and no directory has its place yet
        let (parquet, new) = (wal::parquet_dir(dir.path()), new_dir(dir.path()));
        fs::rename(&parquet, &new).unwrap();
        fs::write(marker(&new), "x").unwrap();
        fs::create_dir_all(import_dir(dir.path()).join("old-parquet")).unwrap();
        apply(dir.path()).unwrap();
        assert_eq!(ids(dir.path()), deliveries(40..56));

        // as a first run leaves it that stopped after the swap
        fs::write(marker(&parquet), "x").unwrap();
        fs::create_dir_all(&new).unwrap();
        apply(dir.path()).unwrap();
        assert_eq!(ids(dir.path()), deliveries(40..56));
        for left in ["import", "parquet.new", "parquet/.import"] {
            assert!(!dir.path().join(left).exists(), "{left} is left");
        }
    }

    #[tokio::test]
    async fn sequences_that_a_start_left_out_stay_left_out() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 50, 56);
        // a stop that was not clean, then a start and a clean stop with
        // no delivery between: an empty segment far after the last event
        wal::mark_unclean(dir.path()).unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let reserved = w.next_seq;
        assert!(reserved > 1_000_000);
        w.close().unwrap();
        drop(w);

        let file = daily(source.path(), "day.parquet", (40..50).map(sample).collect());
        prepare(dir.path(), None, &[file], None).await.unwrap();
        apply(dir.path()).unwrap();
        assert_eq!(ids(dir.path()), deliveries(40..56));
        let mut w = Writer::open(dir.path()).unwrap();
        assert!(w.append(sample(56)).unwrap() > 1_000_000);
    }

    #[test]
    fn an_apply_waits_for_the_receiver_and_the_receiver_for_an_apply() {
        let dir = tempfile::tempdir().unwrap();
        let running = admin::receiver_lock(dir.path(), "").unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let data = dir.path().to_path_buf();
        let command = std::thread::spawn(move || {
            let stopped = admin::receiver_stopped(&data).unwrap();
            tx.send(()).unwrap();
            // a receiver that starts now must wait
            std::thread::sleep(Duration::from_millis(200));
            drop(stopped);
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "the command did not wait"
        );
        drop(running);
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let started = std::time::Instant::now();
        let _running = admin::receiver_lock(dir.path(), "").unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(100),
            "the receiver did not wait"
        );
        command.join().unwrap();
    }
}
