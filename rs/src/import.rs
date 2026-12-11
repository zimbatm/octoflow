//! The history of an archive in front of the events of a data directory.
//!
//! A sequence is the place of an event in time, so the history needs
//! sequences below the first event of the directory. A directory that
//! began at sequence 1 has no room there. One that began higher, with
//! `ingest --first-sequence`, has: the import puts the history into
//! that room, and no event that is there moves.
//!
//! The import only adds files, the newest first. Each state on the way
//! is a directory with a part of the history, with no hole. So it needs
//! no way back and no second step: a run that stops is run again, and
//! adds what is still missing. The receiver, the readers and the backup
//! run all the time.

use crate::event::Event;
use crate::{admin, archive, pack, wal};
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use object_store::path::Path as Key;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::HashSet;
use std::fs;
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

fn staging_dir(data: &Path) -> PathBuf {
    data.join("import")
}

fn sync_dir(dir: &Path) -> Result<()> {
    fs::File::open(dir)?.sync_all()?;
    Ok(())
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

/// What a run decided before it put a file in place: the time of the
/// first event that was there, its sequence, and the number of events
/// of the history. A run that finds it finishes that plan, and decides
/// nothing again: the first event of the directory is by then one of
/// the history, and a new look would give another answer.
struct Plan {
    until: i64,
    floor: u64,
    count: u64,
}

pub fn plan_path(data: &Path) -> PathBuf {
    wal::state_dir(data).join("import.plan")
}

fn read_plan(data: &Path) -> Result<Option<Plan>> {
    let text = match fs::read_to_string(plan_path(data)) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).context("read the plan of the import"),
    };
    let numbers: Vec<&str> = text.split_whitespace().collect();
    let [until, floor, count] = numbers[..] else {
        bail!("state/import.plan is damaged");
    };
    Ok(Some(Plan {
        until: until.parse()?,
        floor: floor.parse()?,
        count: count.parse()?,
    }))
}

fn write_whole(path: &Path, text: &str) -> Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    sync_dir(path.parent().context("a path with no directory")?)
}

/// The time of the event with sequence `floor`, the first one that is
/// not history, and the ids of the minutes after it, from the packed
/// files and the log.
fn boundary(data: &Path, floor: u64) -> Result<(i64, HashSet<String>)> {
    // The log before the files: a segment that is packed between the
    // two looks is then in the files. The other order would miss it.
    let mut in_log: Vec<(i64, String)> = Vec::new();
    for (_, segment) in wal::list_segments(data)? {
        match wal::read_segment(&segment) {
            Ok(read) => in_log.extend(read.events.into_iter().map(|e| (e.received_at_ms, e.id))),
            // packed and removed since the listing
            Err(_) if !segment.exists() => {}
            Err(e) => return Err(e),
        }
    }
    let files: Vec<_> = wal::list_parquet(data)?
        .into_iter()
        .filter(|file| file.0 >= floor)
        .collect();
    let first = files
        .first()
        .filter(|file| file.0 == floor)
        .context("the file of the first event is not there")?;
    let start = pack::read_ids(&first.2)?
        .first()
        .map(|row| row.1)
        .context("a packed file with no row")?;
    let mut ids = HashSet::new();
    for (_, _, path) in &files {
        let rows = pack::read_ids(path)?;
        if rows.first().is_none_or(|row| row.1 > start + OVERLAP_MS) {
            break;
        }
        ids.extend(rows.into_iter().map(|row| row.0));
    }
    // a young directory: its first minutes reach into the log
    ids.extend(
        in_log
            .into_iter()
            .filter(|(ts, _)| *ts <= start + OVERLAP_MS)
            .map(|(_, id)| id),
    );
    Ok((start, ids))
}

struct History {
    dir: PathBuf,
    writer: Option<pack::FileWriter>,
    part: Vec<Event>,
    in_file: usize,
    events: u64,
    last_ts: i64,
    /// the ids of the last `OVERLAP_MS`: one day of the archive has each
    /// id once, two days can share one at midnight
    recent: std::collections::VecDeque<(i64, String)>,
    recent_ids: HashSet<String>,
    twice: u64,
}

impl History {
    fn add(&mut self, mut event: Event) -> Result<()> {
        while let Some((ts, _)) = self.recent.front() {
            if *ts >= event.received_at_ms - OVERLAP_MS {
                break;
            }
            let (_, id) = self.recent.pop_front().expect("it has a front");
            self.recent_ids.remove(&id);
        }
        if !self.recent_ids.insert(event.id.clone()) {
            self.twice += 1;
            return Ok(());
        }
        self.recent
            .push_back((event.received_at_ms, event.id.clone()));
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
        let file = fs::File::options().write(true).open(&path)?;
        file.set_modified(at)?;
        file.sync_all()?;
        Ok(())
    }
}

fn day_of(ms: i64) -> NaiveDate {
    chrono::DateTime::from_timestamp_millis(ms)
        .unwrap_or_default()
        .date_naive()
}

/// Puts the events of an archive that are older than those of the data
/// directory in front of them. The source is the daily files of `daily`
/// in the bucket, from `from` to the day of the first event of the
/// directory, or `files`, oldest first. The units run meanwhile; the
/// receiver must have taken its first events.
pub async fn import(
    data: &Path,
    bucket: Option<(&dyn ObjectStore, &str)>,
    files: &[PathBuf],
    from: Option<NaiveDate>,
) -> Result<()> {
    import_until(data, bucket, files, from, usize::MAX).await
}

/// As `import`. It stops as a killed process does after it put
/// `stop_after` files in place.
async fn import_until(
    data: &Path,
    bucket: Option<(&dyn ObjectStore, &str)>,
    files: &[PathBuf],
    from: Option<NaiveDate>,
    stop_after: usize,
) -> Result<()> {
    if files.is_empty() && bucket.is_none() {
        bail!("no source: give daily files, or the bucket of the archive");
    }
    let parquet = wal::parquet_dir(data);
    let owner = Owner::of(&parquet).context("the data directory has no packed files: the receiver must have run for five minutes before an import")?;
    // To the end: the backup looks at no file meanwhile, and no other
    // command changes one.
    let _lock = admin::lock(data)?;
    owner.take(&wal::state_dir(data))?;
    let staging = staging_dir(data);
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }
    let plan = read_plan(data)?;
    let floor = match &plan {
        Some(plan) => plan.floor,
        None => {
            let first = wal::list_parquet(data)?
                .first()
                .map(|file| file.0)
                .context("the data directory has no packed file yet: run the import five minutes after the receiver started")?;
            // The room below the first file is free only if no file was
            // ever there. The retention takes the first files away, and
            // the bucket keeps them under their sequences.
            let lowest = wal::read_lowest(data).context("this data directory has no record of its lowest sequence: it began with a version before the import. Begin a new directory")?;
            if lowest != first {
                bail!("the directory began at sequence {lowest} and its first file now begins at {first}: the retention took the files before it, and the bucket has them. An import can be the first thing only; begin a new directory, and import with --from before the retention takes its first file");
            }
            first
        }
    };
    let (until, there) = boundary(data, floor)?;
    if plan.as_ref().is_some_and(|plan| plan.until != until) {
        bail!("the first event of the directory is not the one of the import that began: a wipe changed it. Remove state/import.plan and the files below sequence {floor}, and import again");
    }
    fs::create_dir(&staging)?;

    // First all files of the history beside the data, numbered from 1:
    // how many events there are says which sequences they get.
    let mut history = History {
        dir: staging.clone(),
        writer: None,
        part: Vec::new(),
        in_file: 0,
        events: 0,
        last_ts: i64::MIN,
        recent: std::collections::VecDeque::new(),
        recent_ids: HashSet::new(),
        twice: 0,
    };
    let (mut read, mut later, mut twice, mut absent) = (0u64, 0u64, 0u64, 0u64);
    let mut read_ts = i64::MIN;
    let mut take = |path: &Path, history: &mut History| -> Result<()> {
        let before = history.events;
        pack::scan(path, None, &mut |_, event, _| {
            read += 1;
            if event.received_at_ms < read_ts {
                bail!(
                    "the archive is not in the order of time at delivery {}: give the files oldest first",
                    event.id
                );
            }
            read_ts = event.received_at_ms;
            if pack::is_wiped(&event) {
            } else if there.contains(&event.id) {
                twice += 1;
            } else if event.received_at_ms >= until {
                // also at the same millisecond: the event that is there
                // can be this one after a wipe took its id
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

    let staged = async {
        for file in files {
            take(file, &mut history)?;
        }
        if let Some((store, daily)) = bucket.filter(|_| files.is_empty()) {
            let last = day_of(until);
            let from_given = from.is_some();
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
                        // the days before the archive began are no hole
                        if found || from_given {
                            missing.push(day.to_string());
                        }
                        continue;
                    }
                    Err(e) => return Err(e).with_context(|| format!("download {key}")),
                };
                if !missing.is_empty() {
                    break;
                }
                found = true;
                let local = staging.join(format!(".source-{day}.parquet"));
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
        history.close()
    }
    .await;
    if let Err(e) = staged {
        fs::remove_dir_all(&staging)?;
        return Err(e);
    }
    let count = history.events;
    twice += history.twice;
    println!(
        "import: {count} events to add, of {read} read; {later} are from the time that the directory has, {twice} are there already or twice in the archive"
    );
    if absent > 0 {
        println!("import: {absent} events of the archive from the first 10 minutes of the directory are not in the directory; they are not added");
    }
    if let Some(plan) = &plan {
        if plan.count != count {
            fs::remove_dir_all(&staging)?;
            bail!("the import that began had {} events to add, and the archive gives {count} now: give the same source, or remove state/import.plan and the files below sequence {floor} and import again", plan.count);
        }
    } else if count == 0 {
        fs::remove_dir_all(&staging)?;
        println!("import: the archive has nothing older than the directory; nothing changed");
        return Ok(());
    }
    // the history ends right before the first event that is there
    if count >= floor {
        fs::remove_dir_all(&staging)?;
        bail!("no room: the directory begins at sequence {floor} and the history has {count} events. An import does not move the events that are there. Begin a new data directory with a first sequence above {count}, for example ingest --first-sequence 1000000000, and import into that");
    }
    let base = floor - 1 - count;

    // From here a second run finishes this plan and decides nothing.
    write_whole(&plan_path(data), &format!("{until} {floor} {count}\n"))?;
    owner.take(&wal::state_dir(data))?;
    // Before the first file: the history has sequences below the
    // position of the backup, so the backup begins again and sends every
    // file. It cannot look before this command is done.
    archive::write_cursor(data, 0)?;
    owner.take(&wal::state_dir(data))?;

    let mut staged: Vec<(u64, u64, PathBuf)> = Vec::new();
    for entry in fs::read_dir(&staging)? {
        let path = entry?.path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if let Some((first, last)) = wal::parse_parquet_name(&name) {
            staged.push((first, last, path.clone()));
        }
    }
    // The newest first, and each one on the disk before the next: what
    // is in place is at each moment a history with no hole, also after
    // a power loss.
    staged.sort();
    let mut placed = 0;
    for (first, last, path) in staged.iter().rev() {
        let target = parquet.join(wal::parquet_name(base + first, base + last));
        // from the run before this one
        if target.exists() {
            continue;
        }
        if placed == stop_after {
            bail!("stopped after {placed} files");
        }
        owner.take(path)?;
        fs::rename(path, &target)?;
        sync_dir(&parquet)?;
        placed += 1;
    }
    // the room is used: a later import does not begin above it
    wal::write_lowest(data, base + 1)?;
    fs::remove_file(plan_path(data))?;
    sync_dir(&wal::state_dir(data))?;
    owner.take(&wal::state_dir(data))?;
    fs::remove_dir_all(&staging)?;
    sync_dir(data)?;
    println!(
        "import: {count} events are in place, in {} files, as the sequences {} to {}. Start the readers again, one after the other, when it suits: they have the history already, and a start gives them the links between events as a reader has them that began with it.",
        staged.len(),
        base + 1,
        base + count
    );
    Ok(())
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

    /// A data directory that began at sequence `first` and took the
    /// deliveries `from..to`, in two packed files and a log segment.
    fn directory(dir: &Path, first: u64, from: u64, to: u64) {
        let mut w = Writer::open_from(dir, first).unwrap();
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

    /// Every event of the packed files with its sequence: no hole, and
    /// in the order of time.
    fn all(data: &Path) -> Vec<(u64, String)> {
        let mut out = Vec::new();
        let (mut next, mut ts) = (None, i64::MIN);
        for (first, last, path) in wal::list_parquet(data).unwrap() {
            assert_eq!(
                next.unwrap_or(first),
                first,
                "a hole or an overlap before {}",
                path.display()
            );
            let rows = pack::read_file(&path, first).unwrap();
            assert_eq!(rows.len() as u64, last - first + 1);
            next = Some(last + 1);
            for (e, f) in rows {
                assert!(
                    e.received_at_ms >= ts,
                    "{} is before its place in time",
                    e.id
                );
                ts = e.received_at_ms;
                assert_eq!(f, extract(&e.event, &e.payload).unwrap());
                out.push((e.seq, e.id));
            }
        }
        out
    }

    fn ids(data: &Path) -> Vec<String> {
        all(data).into_iter().map(|e| e.1).collect()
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

    #[tokio::test]
    async fn the_history_goes_into_the_room_below_and_nothing_moves() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 1000, 50, 80);
        let store = InMemory::new();
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        let sent_before = keys(&store).await;
        let files_before: Vec<_> = wal::list_parquet(dir.path()).unwrap();
        // a reader that runs all through
        let reader = Store::open(dir.path(), Vec::new()).unwrap();
        assert_eq!(reader.head(), 1029);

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
        let file = daily(source.path(), "day.parquet", archive_events);
        import(dir.path(), None, &[file], None).await.unwrap();

        let events = all(dir.path());
        assert_eq!(events.first().unwrap().0, 950);
        let packed: Vec<String> = events.iter().map(|e| e.1.clone()).collect();
        assert_eq!(
            packed,
            deliveries(0..70),
            "each delivery once, in the order of time"
        );
        // the files that were there are the same files under the same names
        for file in &files_before {
            assert!(wal::list_parquet(dir.path()).unwrap().contains(file));
        }
        assert!(!staging_dir(dir.path()).exists());

        // the reader has the history with no restart
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while reader.fetch(&[950], false).unwrap().is_empty() {
            assert!(
                std::time::Instant::now() < until,
                "the reader did not see the history"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let got = reader.fetch(&[950, 999, 1000, 1029], true).unwrap();
        let got: Vec<&str> = got.iter().map(|e| e.0.id.as_str()).collect();
        assert_eq!(
            got,
            ["delivery-0", "delivery-49", "delivery-50", "delivery-79"]
        );

        // the backup begins again and sends every file; a host that lost
        // its disk gets all of it
        assert_eq!(archive::read_cursor(dir.path()), 0);
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        let sent = keys(&store).await;
        assert_eq!(sent.len(), wal::list_parquet(dir.path()).unwrap().len());
        assert!(sent_before.iter().all(|key| sent.contains(key)));
        let fresh = tempfile::tempdir().unwrap();
        admin::restore(fresh.path(), &store, "events", None, false)
            .await
            .unwrap();
        assert_eq!(ids(fresh.path()), deliveries(0..70));

        // the receiver goes on where it was
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.append(sample(80)).unwrap(), 1030);
    }

    #[tokio::test]
    async fn a_directory_with_no_room_is_not_touched() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        // room for 10 events
        directory(dir.path(), 11, 50, 56);
        let store = InMemory::new();
        archive::pass(&backup(dir.path(), 0), &store).await.unwrap();
        let cursor = archive::read_cursor(dir.path());
        let before = all(dir.path());

        let more = daily(
            source.path(),
            "more.parquet",
            (39..50).map(sample).collect(),
        );
        assert!(import(dir.path(), None, &[more], None).await.is_err());
        assert_eq!(all(dir.path()), before);
        assert_eq!(archive::read_cursor(dir.path()), cursor);
        assert!(!staging_dir(dir.path()).exists());
        assert!(!plan_path(dir.path()).exists());

        // exactly as many as there is room for
        let fits = daily(
            source.path(),
            "fits.parquet",
            (40..50).map(sample).collect(),
        );
        import(dir.path(), None, &[fits], None).await.unwrap();
        let events = all(dir.path());
        assert_eq!(events.first().unwrap().0, 1);
        assert_eq!(ids(dir.path()), deliveries(40..54));
    }

    /// The archive for the run that stops: 9,000 deliveries before the
    /// directory, with rows of one millisecond on both sides of each
    /// file of the history, and one that the directory has under a
    /// later time, long before the rest.
    fn archive_with_ties() -> Vec<Event> {
        let mut events: Vec<Event> = (0..9000)
            .map(|n| {
                let mut event = sample(n);
                // two deliveries in each millisecond
                event.received_at_ms = sample(n / 2).received_at_ms;
                event
            })
            .collect();
        let mut again = sample(9003);
        again.received_at_ms = sample(100).received_at_ms;
        events.insert(201, again);
        events
    }

    #[tokio::test]
    async fn a_run_that_stops_is_finished_by_a_second_one_to_the_same_result() {
        let source = tempfile::tempdir().unwrap();
        let file = daily(source.path(), "day.parquet", archive_with_ties());
        // the same directory twice: one import runs through
        let (whole, cut) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        for dir in [&whole, &cut] {
            directory(dir.path(), 100_000, 9000, 9006);
        }
        import(whole.path(), None, std::slice::from_ref(&file), None)
            .await
            .unwrap();
        let want = all(whole.path());
        assert_eq!(want.len(), 9000 + 4);
        assert_eq!(want.first().unwrap().0, 100_000 - 9000);

        // the other one stops after the first of its three files
        let store = InMemory::new();
        archive::pass(&backup(cut.path(), 1), &store).await.unwrap();
        let stopped = import_until(cut.path(), None, std::slice::from_ref(&file), None, 1).await;
        assert!(stopped.is_err());
        let part = all(cut.path());
        assert_eq!(
            part.len(),
            9000 - 2 * 4096 + 4,
            "the newest file of the history and what was there"
        );
        // The backup and the receiver go on meanwhile. The file of the
        // history is as old as its events, and the backup keeps a day:
        // it stays all the same, the import is not done.
        archive::pass(&backup(cut.path(), 1), &store).await.unwrap();
        assert_eq!(all(cut.path()), part);
        let mut w = Writer::open(cut.path()).unwrap();
        assert_eq!(w.append(sample(9006)).unwrap(), 100_006);
        w.close().unwrap();
        drop(w);

        // the second run decides nothing again: the same events at the
        // same sequences as the run that did not stop
        import(cut.path(), None, std::slice::from_ref(&file), None)
            .await
            .unwrap();
        assert_eq!(all(cut.path()), want);
        assert!(!plan_path(cut.path()).exists());
        assert!(!staging_dir(cut.path()).exists());
        // and now the backup takes the old files from the disk
        archive::pass(&backup(cut.path(), 1), &store).await.unwrap();
        archive::pass(&backup(cut.path(), 1), &store).await.unwrap();
        assert!(all(cut.path()).len() < want.len());
        let fresh = tempfile::tempdir().unwrap();
        admin::restore(fresh.path(), &store, "events", None, false)
            .await
            .unwrap();
        assert_eq!(all(fresh.path()), want, "the bucket has all of it");
    }

    #[tokio::test]
    async fn a_second_run_with_another_archive_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 100_000, 9000, 9006);
        let file = daily(
            source.path(),
            "day.parquet",
            (0..9000).map(sample).collect(),
        );
        assert!(
            import_until(dir.path(), None, std::slice::from_ref(&file), None, 1)
                .await
                .is_err()
        );
        let part = all(dir.path());
        let other = daily(
            source.path(),
            "other.parquet",
            (10..9000).map(sample).collect(),
        );
        assert!(import(dir.path(), None, &[other], None).await.is_err());
        assert_eq!(all(dir.path()), part);
        import(dir.path(), None, &[file], None).await.unwrap();
        assert_eq!(ids(dir.path()), deliveries(0..9004));
    }

    #[tokio::test]
    async fn an_import_is_only_for_a_directory_that_has_its_first_file() {
        let source = tempfile::tempdir().unwrap();
        let file = daily(source.path(), "day.parquet", (0..10).map(sample).collect());

        // no event yet: the receiver has not run
        let empty = tempfile::tempdir().unwrap();
        assert!(
            import(empty.path(), None, std::slice::from_ref(&file), None)
                .await
                .is_err()
        );
        fs::create_dir_all(wal::parquet_dir(empty.path())).unwrap();
        fs::create_dir_all(wal::wal_dir(empty.path())).unwrap();
        assert!(
            import(empty.path(), None, std::slice::from_ref(&file), None)
                .await
                .is_err()
        );
        assert!(wal::list_parquet(empty.path()).unwrap().is_empty());

        // the retention took the first file: the bucket has it under its
        // sequences, and the room below the next one is not free
        let dir = tempfile::tempdir().unwrap();
        directory(dir.path(), 1000, 50, 56);
        let first = wal::list_parquet(dir.path()).unwrap().remove(0);
        fs::remove_file(&first.2).unwrap();
        let before = all(dir.path());
        assert!(import(dir.path(), None, std::slice::from_ref(&file), None)
            .await
            .is_err());
        assert_eq!(all(dir.path()), before);

        // a directory from before the record of the lowest sequence
        let old = tempfile::tempdir().unwrap();
        directory(old.path(), 1000, 50, 56);
        fs::remove_file(wal::state_dir(old.path()).join("first.sequence")).unwrap();
        assert!(import(old.path(), None, std::slice::from_ref(&file), None)
            .await
            .is_err());

        // no source
        let dir = tempfile::tempdir().unwrap();
        directory(dir.path(), 1000, 50, 56);
        assert!(import(dir.path(), None, &[], None).await.is_err());
        // and a second import, further back, while the first file is there
        import(dir.path(), None, std::slice::from_ref(&file), None)
            .await
            .unwrap();
        let older: Vec<Event> = (0..5)
            .map(|n| {
                let mut event = sample(n);
                event.received_at_ms -= 86_400_000;
                event.id = format!("older-{n}");
                event
            })
            .collect();
        let older = daily(source.path(), "older.parquet", older);
        import(dir.path(), None, &[older], None).await.unwrap();
        let got = ids(dir.path());
        assert_eq!(got.len(), 5 + 10 + 4);
        assert_eq!(got[0], "older-0");
        assert_eq!(all(dir.path()).first().unwrap().0, 1000 - 15);
    }

    #[tokio::test]
    async fn a_wiped_first_event_does_not_come_back() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 1000, 50, 56);
        // the archive has the first event of the directory, at its time
        let file = daily(source.path(), "day.parquet", (40..51).map(sample).collect());
        let selector = admin::Selector {
            ids: vec!["delivery-50".into()],
            ..Default::default()
        };
        admin::wipe(dir.path(), "", None, &selector, false)
            .await
            .unwrap();
        import(dir.path(), None, &[file], None).await.unwrap();
        let got = ids(dir.path());
        assert!(!got.contains(&"delivery-50".to_string()));
        assert_eq!(got.len(), 10 + 4);
    }

    #[tokio::test]
    async fn a_delivery_in_two_daily_files_is_added_once() {
        let source = tempfile::tempdir().unwrap();
        // the second file has the last delivery of the first one again,
        // some minutes later by its clock
        let a = daily(source.path(), "a.parquet", (0..5000).map(sample).collect());
        let mut again = sample(4999);
        again.received_at_ms += 5 * 60 * 1000;
        let mut later: Vec<Event> = vec![again];
        later.extend((5000..9000).map(|n| {
            let mut event = sample(n);
            event.received_at_ms += 6 * 60 * 1000;
            event
        }));
        // the directory began after all of them
        let shift = 7 * 60 * 1000;
        let b = daily(source.path(), "b.parquet", later);
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open_from(dir.path(), 100_000).unwrap();
        for n in 9000..9004 {
            let mut event = sample(n);
            event.received_at_ms += shift;
            w.append(event).unwrap();
        }
        let segment = rotated(&mut w);
        pack::pack_segment(dir.path(), &segment).unwrap();
        w.close().unwrap();
        import(dir.path(), None, &[a, b], None).await.unwrap();
        assert_eq!(ids(dir.path()), deliveries(0..9004));
    }

    #[tokio::test]
    async fn an_archive_that_is_not_in_order_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 1000, 50, 56);
        let before = all(dir.path());
        let late = daily(source.path(), "b.parquet", (20..30).map(sample).collect());
        let early = daily(source.path(), "a.parquet", (0..10).map(sample).collect());
        assert!(import(dir.path(), None, &[late, early], None)
            .await
            .is_err());
        assert_eq!(all(dir.path()), before);
        assert!(!staging_dir(dir.path()).exists());
        assert!(!plan_path(dir.path()).exists());
    }

    #[tokio::test]
    async fn a_file_of_the_history_is_as_old_as_its_events() {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        directory(dir.path(), 1000, 50, 56);
        let store = InMemory::new();
        let file = daily(source.path(), "day.parquet", (0..10).map(sample).collect());
        import(dir.path(), None, &[file], None).await.unwrap();
        let files = wal::list_parquet(dir.path()).unwrap();
        let age = fs::metadata(&files[0].2).unwrap().modified().unwrap();
        let at = SystemTime::UNIX_EPOCH + Duration::from_millis(sample(9).received_at_ms as u64);
        assert_eq!(age, at);

        // so the backup, which keeps a day, sends it and takes it from
        // the disk; the bucket keeps it
        archive::pass(&backup(dir.path(), 1), &store).await.unwrap();
        assert_eq!(
            wal::list_parquet(dir.path()).unwrap().len(),
            files.len() - 1
        );
        assert_eq!(keys(&store).await.len(), files.len());
    }

    #[tokio::test]
    async fn the_archive_in_the_bucket_must_have_each_day() {
        let source = tempfile::tempdir().unwrap();
        let day = day_of(sample(0).received_at_ms);
        let ago = |days: u64, n: u64| {
            let mut event = sample(n);
            event.received_at_ms -= days as i64 * 86_400_000;
            event.id = format!("{days}-days-ago-{n}");
            event
        };
        let object = |days: u64| {
            let events: Vec<Event> = (0..5).map(|n| ago(days, n)).collect();
            fs::read(daily(source.path(), "day.parquet", events)).unwrap()
        };
        let key = |days: u64| Key::from(format!("daily/{}.parquet", day - chrono::Days::new(days)));
        let store = InMemory::new();
        for days in [0, 1, 2] {
            store.put(&key(days), object(days).into()).await.unwrap();
        }
        let fresh = || {
            let dir = tempfile::tempdir().unwrap();
            directory(dir.path(), 1000, 50, 56);
            dir
        };
        let from = |days: u64| Some(day - chrono::Days::new(days));
        let source = Some((&store as &dyn ObjectStore, "daily"));

        // the days before the archive began are no hole
        let dir = fresh();
        import(dir.path(), source, &[], None).await.unwrap();
        let got = ids(dir.path());
        assert_eq!(got.len(), 15 + 4);
        assert_eq!(got[0], "2-days-ago-0");
        assert_eq!(got[14], "0-days-ago-4");
        assert_eq!(got[15], "delivery-50");

        // a first day that was asked for and is not there
        let dir = fresh();
        assert!(import(dir.path(), source, &[], from(3)).await.is_err());
        // a day in the middle
        store.delete(&key(1)).await.unwrap();
        assert!(import(dir.path(), source, &[], None).await.is_err());
        // the day of the first event of the directory
        store.put(&key(1), object(1).into()).await.unwrap();
        store.delete(&key(0)).await.unwrap();
        assert!(import(dir.path(), source, &[], None).await.is_err());
        // nothing under the prefix
        let other = Some((&store as &dyn ObjectStore, "other"));
        assert!(import(dir.path(), other, &[], None).await.is_err());
        // each time nothing changed
        assert_eq!(ids(dir.path()), deliveries(50..54));
        assert!(!staging_dir(dir.path()).exists());
        // and with the days that are there, from the day asked for
        store.put(&key(0), object(0).into()).await.unwrap();
        import(dir.path(), source, &[], from(1)).await.unwrap();
        assert_eq!(ids(dir.path()).len(), 10 + 4);
    }
}
