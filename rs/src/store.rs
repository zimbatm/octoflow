//! The read side. It shares only the data directory with the writer: it
//! loads the packed files, follows the segments, and keeps one small
//! entry per event in memory.

use crate::event::{extract, is_issue_type, is_pr_type, Event, Fields};
use crate::{pack, wal};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

#[derive(Clone, Copy, Debug)]
pub struct Entry {
    pub seq: u64,
    pub ts: i64,
    pub org: u64,
    pub repo: u64,
    pub sender: u64,
    pub number: u32,
    pub typ: u16,
    /// 0 when the event has no ref
    pub git_ref: u32,
}

#[derive(Default)]
struct Interner {
    ids: HashMap<String, u16>,
    names: Vec<String>,
}

impl Interner {
    fn intern(&mut self, s: &str) -> u16 {
        if let Some(&i) = self.ids.get(s) {
            return i;
        }
        let i = self.names.len() as u16;
        self.names.push(s.to_string());
        self.ids.insert(s.to_string(), i);
        i
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Thread {
    Pr,
    Issue,
}

/// What a route and its `type` parameter select. Empty `types` is all.
#[derive(Clone, Default, Debug)]
pub struct Filter {
    pub org: Option<u64>,
    pub repo: Option<u64>,
    pub user: Option<u64>,
    pub thread: Option<(Thread, u32)>,
    pub types: Vec<String>,
    /// branch names or full refs; empty is all
    pub refs: Vec<String>,
}

struct Resolved {
    org: Option<u64>,
    repo: Option<u64>,
    user: Option<u64>,
    number: Option<u32>,
    types: Option<Vec<u16>>,
    refs: Option<Vec<u32>>,
}

impl Resolved {
    fn matches(&self, e: &Entry) -> bool {
        self.org.is_none_or(|v| v == e.org)
            && self.repo.is_none_or(|v| v == e.repo)
            && self.user.is_none_or(|v| v == e.sender)
            && self.number.is_none_or(|v| v == e.number)
            && self.types.as_ref().is_none_or(|t| t.contains(&e.typ))
            && self.refs.as_ref().is_none_or(|r| r.contains(&e.git_ref))
    }
}

pub struct Live {
    pub entry: Entry,
    pub event: Event,
    pub fields: Fields,
}

#[derive(Clone)]
pub enum Msg {
    Event(Arc<Live>),
    /// entries entered the index without a message; read the index again
    Resync,
}

struct Segment {
    first: u64,
    file: Arc<File>,
    offsets: Vec<u64>,
}

#[derive(Default)]
struct Inner {
    entries: Vec<Entry>,
    types: Interner,
    refs: HashMap<String, u32>,
    orgs: HashMap<String, u64>,
    repos: HashMap<String, u64>,
    users: HashMap<String, u64>,
    parquet: Vec<(u64, u64, PathBuf)>,
    segments: Vec<Segment>,
    bad: HashSet<PathBuf>,
}

impl Inner {
    fn head(&self) -> u64 {
        self.entries.last().map_or(0, |e| e.seq)
    }

    fn add(&mut self, seq: u64, ts: i64, event: &str, f: &Fields) -> Entry {
        let (org, repo, sender) = (
            f.organization_id.parse().unwrap_or(0),
            f.repository_id.parse().unwrap_or(0),
            f.sender_id.parse().unwrap_or(0),
        );
        if org != 0 && !f.organization.is_empty() {
            self.orgs.insert(f.organization.to_lowercase(), org);
        }
        if repo != 0 && !f.repository.is_empty() {
            self.repos.insert(f.repository.to_lowercase(), repo);
        }
        if sender != 0 && !f.sender.is_empty() {
            self.users.insert(f.sender.to_lowercase(), sender);
        }
        let git_ref = if f.git_ref.is_empty() {
            0
        } else {
            let next = self.refs.len() as u32 + 1;
            *self.refs.entry(f.git_ref.clone()).or_insert(next)
        };
        let entry = Entry {
            seq,
            ts,
            org,
            repo,
            sender,
            number: f.number.min(u32::MAX as u64) as u32,
            typ: self.types.intern(event),
            git_ref,
        };
        self.entries.push(entry);
        entry
    }

    /// A name without refs/ is a branch: a push carries refs/heads/main,
    /// a create or delete carries main. A ref that no event had yet has
    /// no id, and matches none.
    fn resolve_refs(&self, wanted: &[String]) -> Option<Vec<u32>> {
        if wanted.is_empty() {
            return None;
        }
        let mut ids = Vec::new();
        for want in wanted {
            ids.extend(self.refs.get(want));
            if !want.starts_with("refs/") {
                ids.extend(self.refs.get(&format!("refs/heads/{want}")));
            }
        }
        Some(ids)
    }

    fn resolve(&self, f: &Filter) -> Resolved {
        let mut names: Vec<&str> = f.types.iter().map(String::as_str).collect();
        if let Some((thread, _)) = f.thread {
            let of_thread: fn(&str) -> bool = if thread == Thread::Pr {
                is_pr_type
            } else {
                is_issue_type
            };
            if names.is_empty() {
                names = self
                    .types
                    .names
                    .iter()
                    .map(String::as_str)
                    .filter(|n| of_thread(n))
                    .collect();
                // no event of the thread yet: an empty list would mean all
                names.push("");
            } else {
                names.retain(|n| of_thread(n));
                names.push("");
            }
        }
        Resolved {
            org: f.org,
            repo: f.repo,
            user: f.user,
            number: f.thread.map(|t| t.1),
            refs: self.resolve_refs(&f.refs),
            types: if names.is_empty() {
                None
            } else {
                Some(
                    names
                        .iter()
                        .filter_map(|n| self.types.ids.get(*n).copied())
                        .collect(),
                )
            },
        }
    }
}

enum Loc {
    Parquet(PathBuf, u64, usize),
    Wal(Arc<File>, u64),
}

pub struct Stats {
    pub events: usize,
    pub first_ts: Option<i64>,
    pub last_ts: Option<i64>,
    pub head: u64,
    pub files: usize,
    pub segments: usize,
}

/// Tells when the writer or the packer changed a file, so the reader
/// does not look every few milliseconds. `None` when the kernel gives
/// no watch; the reader then looks on a timer.
fn watch(data: &Path) -> Option<std::sync::mpsc::Receiver<()>> {
    use inotify::{Inotify, WatchMask};
    let mut inotify = Inotify::init().ok()?;
    let mask = WatchMask::MODIFY | WatchMask::CREATE | WatchMask::MOVED_TO | WatchMask::DELETE;
    for dir in [wal::wal_dir(data), wal::parquet_dir(data)] {
        inotify.watches().add(dir, mask).ok()?;
    }
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("watch".into())
        .spawn(move || {
            let mut buffer = [0u8; 4096];
            // one wake for any number of events: the reader looks at all
            while inotify.read_events_blocking(&mut buffer).is_ok() {
                let _ = tx.try_send(());
            }
        })
        .ok()?;
    Some(rx)
}

/// The segment that the read side follows.
struct Following {
    first: u64,
    path: PathBuf,
    inode: u64,
    reader: wal::SegmentReader,
    /// a damaged record: nothing more comes from this segment
    failed: bool,
}

pub struct Store {
    data: PathBuf,
    inner: RwLock<Inner>,
    pub tx: broadcast::Sender<Msg>,
}

impl Store {
    /// Loads the packed files and starts to follow the segments.
    pub fn open(data: &Path) -> Result<Arc<Self>> {
        std::fs::create_dir_all(wal::wal_dir(data))?;
        std::fs::create_dir_all(wal::parquet_dir(data))?;
        let store = Arc::new(Self {
            data: data.to_path_buf(),
            inner: RwLock::new(Inner::default()),
            tx: broadcast::channel(4096).0,
        });
        let started = Instant::now();
        store.load_parquet(wal::list_parquet(data)?);
        let stats = store.stats();
        eprintln!(
            "store: {} events from packed files in {:?}",
            stats.events,
            started.elapsed()
        );
        let tail = store.clone();
        std::thread::Builder::new()
            .name("tail".into())
            .spawn(move || tail.tail())?;
        Ok(store)
    }

    /// Makes the index agree with the packed files on disk: the events
    /// of files that are gone leave it, the events of new files enter it
    /// unless a segment already gave them. Returns whether events
    /// entered without a message to the clients.
    fn load_parquet(&self, files: Vec<(u64, u64, PathBuf)>) -> bool {
        let gone: Vec<(u64, u64)> = {
            let inner = self.inner.read().unwrap();
            inner
                .parquet
                .iter()
                .filter(|p| !files.iter().any(|f| f.0 == p.0))
                .map(|p| (p.0, p.1))
                .collect()
        };
        if !gone.is_empty() {
            let mut inner = self.inner.write().unwrap();
            inner.parquet.retain(|p| !gone.iter().any(|g| g.0 == p.0));
            inner
                .entries
                .retain(|e| !gone.iter().any(|g| g.0 <= e.seq && e.seq <= g.1));
            inner.entries.shrink_to_fit();
        }
        let mut added = false;
        for (first, last, path) in files {
            let indexed = {
                let inner = self.inner.read().unwrap();
                if inner.parquet.iter().any(|p| p.0 == first) || inner.bad.contains(&path) {
                    continue;
                }
                inner
                    .entries
                    .binary_search_by_key(&first, |e| e.seq)
                    .is_ok()
            };
            // a file whose events are not in the index: at the start, or a
            // segment that was packed and removed before it was followed
            let rows = if indexed {
                Vec::new()
            } else {
                match pack::read_index(&path) {
                    Ok(rows) => rows,
                    Err(e) => {
                        eprintln!("store: {} is left out: {e:#}", path.display());
                        self.inner.write().unwrap().bad.insert(path);
                        continue;
                    }
                }
            };
            let mut inner = self.inner.write().unwrap();
            let in_order = first > inner.head();
            for (i, row) in rows.iter().enumerate() {
                inner.add(first + i as u64, row.ts, &row.event, &row.fields);
                added = true;
            }
            if !rows.is_empty() && !in_order {
                inner.entries.sort_by_key(|e| e.seq);
                inner.entries.dedup_by_key(|e| e.seq);
            }
            let at = inner.parquet.partition_point(|p| p.0 < first);
            inner.parquet.insert(at, (first, last, path));
            inner.segments.retain(|s| s.first != first);
        }
        added
    }

    fn push(&self, first: u64, offset: u64, event: Event) {
        let fields = extract(&event.event, &event.payload).unwrap_or_default();
        let mut inner = self.inner.write().unwrap();
        if event.seq <= inner.head() {
            return;
        }
        match inner.segments.iter_mut().find(|s| s.first == first) {
            Some(s) if s.first + s.offsets.len() as u64 == event.seq => s.offsets.push(offset),
            _ => {
                eprintln!(
                    "store: sequence {} is out of place in segment {first}",
                    event.seq
                );
                return;
            }
        }
        let entry = inner.add(event.seq, event.received_at_ms, &event.event, &fields);
        drop(inner);
        let _ = self.tx.send(Msg::Event(Arc::new(Live {
            entry,
            event,
            fields,
        })));
    }

    fn follow(&self, first: u64, path: &Path) -> Result<Following> {
        use std::os::unix::fs::MetadataExt;
        let reader = wal::SegmentReader::open(path)?;
        let file = wal::open_segment(path)?;
        let inode = file.metadata()?.ino();
        let mut inner = self.inner.write().unwrap();
        inner.segments.retain(|s| s.first != first);
        inner.segments.push(Segment {
            first,
            file: Arc::new(file),
            offsets: Vec::new(),
        });
        Ok(Following {
            first,
            path: path.to_path_buf(),
            inode,
            reader,
            failed: false,
        })
    }

    fn tail(&self) {
        use std::os::unix::fs::MetadataExt;
        let mut current: Option<Following> = None;
        let mut scanned = Instant::now() - Duration::from_secs(60);
        let wake = watch(&self.data);
        let mut woken = false;
        loop {
            let mut progressed = Self::drain(self, &mut current);
            if !progressed && (woken || scanned.elapsed() >= Duration::from_millis(250)) {
                woken = false;
                scanned = Instant::now();
                // the segments before the files: a segment that is packed
                // and removed after this listing is in the files below
                let segments = wal::list_segments(&self.data).unwrap_or_default();
                match wal::list_parquet(&self.data) {
                    Ok(files) => {
                        if self.load_parquet(files) {
                            let _ = self.tx.send(Msg::Resync);
                        }
                    }
                    Err(e) => eprintln!("store: packed files: {e:#}"),
                }
                // a start of the writer removes an empty segment and makes
                // it again under the same name: another file
                let replaced = current
                    .as_ref()
                    .is_some_and(|c| std::fs::metadata(&c.path).is_ok_and(|m| m.ino() != c.inode));
                if replaced {
                    current = None;
                }
                let head = self.inner.read().unwrap().head();
                let after = current.as_ref().map(|c| c.first);
                let next = segments
                    .into_iter()
                    .find(|(first, _)| after.map_or(*first > head, |a| *first > a));
                if let Some((first, path)) = next {
                    // the next segment exists, so the current one is whole
                    progressed = Self::drain(self, &mut current);
                    match self.follow(first, &path) {
                        Ok(following) => {
                            current = Some(following);
                            progressed = true;
                        }
                        // packed and removed since the listing; its file
                        // comes with the next look
                        Err(e) => eprintln!("store: {}: {e:#}", path.display()),
                    }
                }
            }
            if !progressed {
                // a write or a new file wakes the thread; the wait is only
                // a limit, for a file system that tells nothing
                woken = match &wake {
                    Some(rx) => rx.recv_timeout(Duration::from_secs(1)).is_ok(),
                    None => {
                        std::thread::sleep(Duration::from_millis(50));
                        false
                    }
                };
            }
        }
    }

    fn drain(&self, current: &mut Option<Following>) -> bool {
        let Some(c) = current.as_mut().filter(|c| !c.failed) else {
            return false;
        };
        let mut progressed = false;
        loop {
            match c.reader.next() {
                Ok(Some((offset, event))) => {
                    self.push(c.first, offset, event);
                    progressed = true;
                }
                Ok(None) => return progressed,
                Err(e) => {
                    eprintln!("store: segment {} gives no more records: {e:#}", c.first);
                    c.failed = true;
                    return progressed;
                }
            }
        }
    }

    #[cfg(test)]
    pub fn head(&self) -> u64 {
        self.inner.read().unwrap().head()
    }

    pub fn stats(&self) -> Stats {
        let inner = self.inner.read().unwrap();
        Stats {
            events: inner.entries.len(),
            first_ts: inner.entries.first().map(|e| e.ts),
            last_ts: inner.entries.last().map(|e| e.ts),
            head: inner.head(),
            files: inner.parquet.len(),
            segments: inner.segments.len(),
        }
    }

    pub fn matches(&self, f: &Filter, e: &Entry) -> bool {
        self.inner.read().unwrap().resolve(f).matches(e)
    }

    /// Up to `limit` matching sequences after `after`, and the sequence
    /// that the scan reached.
    pub fn next_matches(&self, f: &Filter, after: u64, limit: usize) -> (Vec<u64>, u64) {
        let inner = self.inner.read().unwrap();
        let r = inner.resolve(f);
        let start = inner.entries.partition_point(|e| e.seq <= after);
        let mut out = Vec::new();
        for e in &inner.entries[start..] {
            if r.matches(e) {
                out.push(e.seq);
                if out.len() == limit {
                    return (out, e.seq);
                }
            }
        }
        (out, inner.head().max(after))
    }

    /// The sequence to read after, so that the last `n` matches follow.
    pub fn start_last(&self, f: &Filter, n: usize) -> u64 {
        let inner = self.inner.read().unwrap();
        if n == 0 {
            return inner.head();
        }
        let r = inner.resolve(f);
        let mut left = n;
        for e in inner.entries.iter().rev() {
            if r.matches(e) {
                left -= 1;
                if left == 0 {
                    return e.seq - 1;
                }
            }
        }
        0
    }

    pub fn start_since(&self, ts: i64) -> u64 {
        let inner = self.inner.read().unwrap();
        let i = inner.entries.partition_point(|e| e.ts < ts);
        inner.entries.get(i).map_or(inner.head(), |e| e.seq - 1)
    }

    pub fn org_id(&self, name: &str) -> Option<u64> {
        self.inner
            .read()
            .unwrap()
            .orgs
            .get(&name.to_lowercase())
            .copied()
    }

    pub fn repo_id(&self, full_name: &str) -> Option<u64> {
        self.inner
            .read()
            .unwrap()
            .repos
            .get(&full_name.to_lowercase())
            .copied()
    }

    pub fn user_id(&self, name: &str) -> Option<u64> {
        self.inner
            .read()
            .unwrap()
            .users
            .get(&name.to_lowercase())
            .copied()
    }

    /// The number of events in each of `n` minutes from `start_ms`.
    pub fn per_minute(&self, start_ms: i64, n: usize) -> Vec<i64> {
        let inner = self.inner.read().unwrap();
        let mut out = vec![0; n];
        let from = inner.entries.partition_point(|e| e.ts < start_ms);
        for e in &inner.entries[from..] {
            if let Some(slot) = out.get_mut(((e.ts - start_ms) / 60_000) as usize) {
                *slot += 1;
            }
        }
        out
    }

    /// The events of the sequences, which must rise. A sequence that
    /// left the index since it was selected is left out; a file that
    /// cannot be read is an error, so that the caller does not go past
    /// its events.
    pub fn fetch(&self, seqs: &[u64]) -> Result<Vec<(Event, Fields)>> {
        let locs: Vec<Loc> = {
            let inner = self.inner.read().unwrap();
            seqs.iter()
                .filter_map(|&seq| {
                    let i = inner.parquet.partition_point(|p| p.1 < seq);
                    if let Some((first, _, path)) = inner.parquet.get(i).filter(|p| p.0 <= seq) {
                        return Some(Loc::Parquet(path.clone(), *first, (seq - first) as usize));
                    }
                    let s = inner.segments.iter().rev().find(|s| s.first <= seq)?;
                    Some(Loc::Wal(
                        s.file.clone(),
                        *s.offsets.get((seq - s.first) as usize)?,
                    ))
                })
                .collect()
        };
        let mut out = Vec::with_capacity(locs.len());
        let mut i = 0;
        while i < locs.len() {
            match &locs[i] {
                Loc::Wal(file, offset) => {
                    let (event, _) = wal::read_record(file, *offset)?
                        .ok_or_else(|| anyhow::anyhow!("a segment is shorter than its index"))?;
                    let fields = extract(&event.event, &event.payload).unwrap_or_default();
                    out.push((event, fields));
                    i += 1;
                }
                Loc::Parquet(path, first, _) => {
                    let mut rows = Vec::new();
                    while let Some(Loc::Parquet(p, _, row)) = locs.get(i) {
                        if p != path {
                            break;
                        }
                        rows.push(*row);
                        i += 1;
                    }
                    out.append(&mut pack::read_rows(path, *first, &rows)?);
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{rotated, sample, Writer};

    fn wait_for(store: &Store, head: u64) {
        let until = Instant::now() + Duration::from_secs(10);
        while store.head() < head {
            assert!(
                Instant::now() < until,
                "head is {}, want {head}",
                store.head()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn all(store: &Store) -> Vec<u64> {
        store.next_matches(&Filter::default(), 0, 100_000).0
    }

    #[test]
    fn the_reader_sees_packed_and_fresh_events_as_one_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..100 {
            w.append(sample(n)).unwrap();
        }
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        for n in 100..150 {
            w.append(sample(n)).unwrap();
        }

        let store = Store::open(dir.path()).unwrap();
        let mut rx = store.tx.subscribe();
        wait_for(&store, 150);

        // live: a record that arrives after the reader started
        w.append(sample(150)).unwrap();
        wait_for(&store, 151);
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            match rx.try_recv() {
                Ok(Msg::Event(l)) if l.entry.seq == 151 => break,
                Ok(_) => {}
                // the head moves a moment before the message goes out
                Err(_) => {
                    assert!(Instant::now() < until, "no message for 151");
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }

        // packing under the reader changes where it reads, not what
        let seg = rotated(&mut w);
        w.append(sample(151)).unwrap();
        pack::pack_segment(dir.path(), &seg).unwrap();
        wait_for(&store, 152);
        std::thread::sleep(Duration::from_millis(600));

        let seqs = all(&store);
        assert_eq!(seqs, (1..=152).collect::<Vec<u64>>());
        let events = store.fetch(&seqs).unwrap();
        assert_eq!(events.len(), 152);
        for (i, (e, _)) in events.iter().enumerate() {
            assert_eq!((e.seq, &e.id), (i as u64 + 1, &format!("delivery-{i}")));
        }

        let repo = Filter {
            repo: Some(10),
            ..Default::default()
        };
        assert_eq!(store.next_matches(&repo, 0, 1000).0.len(), 76);
        assert_eq!(store.start_last(&repo, 3), 146);
        assert_eq!(store.next_matches(&repo, 146, 10).0, vec![147, 149, 151]);
        let pr = Filter {
            repo: Some(10),
            thread: Some((Thread::Pr, 1)),
            ..Default::default()
        };
        // sample(n): pull_request when n % 3 == 0, number n % 4 + 1, repository 10 when n is even
        let want = (0..152u64).filter(|n| n % 12 == 0).count();
        assert_eq!(store.next_matches(&pr, 0, 1000).0.len(), want);
        let typed = Filter {
            types: vec!["pull_request".into()],
            ..Default::default()
        };
        assert_eq!(store.next_matches(&typed, 0, 1000).0.len(), 51);
        assert_eq!(store.repo_id("O/R1"), Some(11));
        assert_eq!(store.start_since(1_796_000_000_100), 100);
        assert_eq!(store.per_minute(1_796_000_000_000, 2), vec![152, 0]);
    }

    #[test]
    fn a_segment_that_is_packed_before_it_is_followed_is_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let early = rotated(&mut w);
        w.append(sample(1)).unwrap();

        // the reader starts when the first segment is gone and its file
        // is not there yet: it can only see the second segment
        let hidden = dir.path().join("early.hidden");
        std::fs::rename(&early, &hidden).unwrap();
        let store = Store::open(dir.path()).unwrap();
        wait_for(&store, 2);
        assert_eq!(all(&store), vec![2]);

        std::fs::rename(&hidden, &early).unwrap();
        pack::pack_segment(dir.path(), &early).unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while all(&store) != vec![1, 2] {
            assert!(Instant::now() < until, "the index has {:?}", all(&store));
            std::thread::sleep(Duration::from_millis(20));
        }
        let events = store.fetch(&[1, 2]).unwrap();
        assert_eq!(
            (&events[0].0.id, &events[1].0.id),
            (&"delivery-0".to_string(), &"delivery-1".to_string())
        );
    }

    #[test]
    fn a_damaged_record_stops_one_segment_and_not_the_reader() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let second = w.size;
        w.append(sample(1)).unwrap();
        w.append(sample(2)).unwrap();
        let damaged = wal::list_segments(dir.path()).unwrap()[0].1.clone();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&damaged)
            .unwrap()
            .write_all_at(b"XXXX", second + 40)
            .unwrap();

        let store = Store::open(dir.path()).unwrap();
        wait_for(&store, 1);
        let seg = rotated(&mut w);
        w.append(sample(3)).unwrap();
        wait_for(&store, 4);
        assert_eq!(all(&store), vec![1, 4]);

        // the packer keeps the damaged segment aside and packs its start
        pack::pack_segment(dir.path(), &seg).unwrap();
        assert!(seg.with_extension("damaged").exists());
        std::thread::sleep(Duration::from_millis(600));
        assert_eq!(all(&store), vec![1, 4]);
        assert_eq!(store.fetch(&[1, 4]).unwrap().len(), 2);
    }

    #[test]
    fn a_segment_that_the_writer_made_again_is_followed() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let store = Store::open(dir.path()).unwrap();
        std::thread::sleep(Duration::from_millis(400));
        // a restart of the writer: the empty segment goes and comes back
        w.close().unwrap();
        drop(w);
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        wait_for(&store, 1);
    }

    #[test]
    fn events_leave_the_index_with_their_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let mut files = Vec::new();
        for n in 0..3 {
            w.append(sample(n)).unwrap();
            w.append(sample(n + 10)).unwrap();
            let seg = rotated(&mut w);
            files.push(pack::pack_segment(dir.path(), &seg).unwrap().unwrap());
        }
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(all(&store), vec![1, 2, 3, 4, 5, 6]);

        std::fs::remove_file(&files[0]).unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while all(&store) != vec![3, 4, 5, 6] {
            assert!(Instant::now() < until, "the index has {:?}", all(&store));
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(store.fetch(&[1, 3]).unwrap().len(), 1);

        // a file that is in the index and cannot be read is an error,
        // so a replay does not go past its events
        std::fs::write(&files[1], b"not a parquet file").unwrap();
        assert!(store.fetch(&[3]).is_err());
    }

    #[test]
    fn a_ref_filter_keeps_the_events_of_a_branch() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let event = |kind: &str, git_ref: &str| Event {
            event: kind.into(),
            payload: format!(r#"{{"ref":"{git_ref}"}}"#).into_bytes(),
            ..sample(0)
        };
        w.append(event("push", "refs/heads/nixos-unstable"))
            .unwrap();
        w.append(event("push", "refs/heads/master")).unwrap();
        w.append(event("push", "refs/tags/nixos-unstable")).unwrap();
        // packed: the ref must come back from the file
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        w.append(event("create", "nixos-unstable")).unwrap();
        w.append(sample(1)).unwrap();
        let store = Store::open(dir.path()).unwrap();
        wait_for(&store, 5);

        let refs = |list: &[&str]| Filter {
            refs: list.iter().map(|r| r.to_string()).collect(),
            ..Default::default()
        };
        let matches = |f: &Filter| store.next_matches(f, 0, 100).0;
        assert_eq!(matches(&refs(&["nixos-unstable"])), vec![1, 4]);
        assert_eq!(
            matches(&refs(&["refs/tags/nixos-unstable", "master"])),
            vec![2, 3]
        );
        assert_eq!(matches(&refs(&["no-such-branch"])), Vec::<u64>::new());
        assert_eq!(store.start_last(&refs(&["nixos-unstable"]), 1), 3);
    }

    #[test]
    fn a_file_that_cannot_be_read_does_not_stop_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        std::fs::write(
            wal::parquet_dir(dir.path()).join(wal::parquet_name(50, 60)),
            b"not a parquet file",
        )
        .unwrap();
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(all(&store), vec![1]);
    }
}
