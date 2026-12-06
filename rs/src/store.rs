//! The read side. It shares only the data directory with the writer: it
//! loads the packed files, follows the segments, and keeps one small
//! entry per event in memory.

use crate::event::{extract, is_issue_type, is_pr_type, Event, Fields};
use crate::{pack, wal};
use anyhow::Result;
use std::collections::HashMap;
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
}

struct Resolved {
    org: Option<u64>,
    repo: Option<u64>,
    user: Option<u64>,
    number: Option<u32>,
    types: Option<Vec<u16>>,
}

impl Resolved {
    fn matches(&self, e: &Entry) -> bool {
        self.org.is_none_or(|v| v == e.org)
            && self.repo.is_none_or(|v| v == e.repo)
            && self.user.is_none_or(|v| v == e.sender)
            && self.number.is_none_or(|v| v == e.number)
            && self.types.as_ref().is_none_or(|t| t.contains(&e.typ))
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
    orgs: HashMap<String, u64>,
    repos: HashMap<String, u64>,
    users: HashMap<String, u64>,
    parquet: Vec<(u64, u64, PathBuf)>,
    segments: Vec<Segment>,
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
        let entry = Entry {
            seq,
            ts,
            org,
            repo,
            sender,
            number: f.number.min(u32::MAX as u64) as u32,
            typ: self.types.intern(event),
        };
        self.entries.push(entry);
        entry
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
        store.load_parquet()?;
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

    /// Takes in the packed files that are not known yet. Their events
    /// are indexed unless the segments already gave them.
    fn load_parquet(&self) -> Result<bool> {
        let known = self.inner.read().unwrap().parquet.last().map_or(0, |p| p.1);
        let mut added = false;
        let files = wal::list_parquet(&self.data)?;
        // the retention removes the oldest files; their events go too
        if let Some(oldest) = files.first().map(|f| f.0) {
            let mut inner = self.inner.write().unwrap();
            if inner.parquet.first().is_some_and(|p| p.0 < oldest) {
                inner.parquet.retain(|p| p.0 >= oldest);
                let gone = inner.entries.partition_point(|e| e.seq < oldest);
                inner.entries.drain(..gone);
                inner.entries.shrink_to_fit();
            }
        }
        for (first, last, path) in files {
            if last <= known {
                continue;
            }
            let head = self.inner.read().unwrap().head();
            let rows = if last > head {
                pack::read_index(&path)?
            } else {
                Vec::new()
            };
            let mut inner = self.inner.write().unwrap();
            for (i, row) in rows.iter().enumerate() {
                let seq = first + i as u64;
                if seq > inner.head() {
                    inner.add(seq, row.ts, &row.event, &row.fields);
                    added = true;
                }
            }
            inner.parquet.push((first, last, path));
            inner.segments.retain(|s| s.first > last);
        }
        Ok(added)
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

    fn tail(&self) {
        let mut current: Option<(u64, wal::SegmentReader)> = None;
        let mut scanned = Instant::now() - Duration::from_secs(60);
        loop {
            let mut progressed = self.drain(&mut current);
            if !progressed && scanned.elapsed() >= Duration::from_millis(250) {
                scanned = Instant::now();
                match self.load_parquet() {
                    Ok(true) => {
                        let _ = self.tx.send(Msg::Resync);
                    }
                    Ok(false) => {}
                    Err(e) => eprintln!("store: packed files: {e:#}"),
                }
                let head = self.inner.read().unwrap().head();
                let after = current.as_ref().map(|c| c.0);
                let next = wal::list_segments(&self.data)
                    .unwrap_or_default()
                    .into_iter()
                    .find(|(first, _)| after.map_or(*first > head, |a| *first > a));
                if let Some((first, path)) = next {
                    // the next segment exists, so the current one is whole
                    progressed = self.drain(&mut current);
                    match (wal::SegmentReader::open(&path), wal::open_segment(&path)) {
                        (Ok(reader), Ok(file)) => {
                            let seg = Segment {
                                first,
                                file: Arc::new(file),
                                offsets: Vec::new(),
                            };
                            self.inner.write().unwrap().segments.push(seg);
                            current = Some((first, reader));
                            progressed = true;
                        }
                        // packed and removed between the listing and the open
                        (Err(e), _) | (_, Err(e)) => eprintln!("store: {}: {e:#}", path.display()),
                    }
                }
            }
            if !progressed {
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }

    fn drain(&self, current: &mut Option<(u64, wal::SegmentReader)>) -> bool {
        let Some((first, reader)) = current else {
            return false;
        };
        let mut progressed = false;
        loop {
            match reader.next() {
                Ok(Some((offset, event))) => {
                    self.push(*first, offset, event);
                    progressed = true;
                }
                Ok(None) => return progressed,
                Err(e) => {
                    eprintln!("store: segment {first}: {e:#}");
                    return progressed;
                }
            }
        }
    }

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

    /// The events of the sequences, which must rise. A sequence whose
    /// file is gone is left out.
    pub fn fetch(&self, seqs: &[u64]) -> Vec<(Event, Fields)> {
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
                    match wal::read_record(file, *offset) {
                        Ok(Some((event, _))) => {
                            let fields = extract(&event.event, &event.payload).unwrap_or_default();
                            out.push((event, fields));
                        }
                        Ok(None) => {}
                        Err(e) => eprintln!("store: segment read: {e:#}"),
                    }
                    i += 1;
                }
                Loc::Parquet(path, first, _) => {
                    let mut rows = Vec::new();
                    while let Some(Loc::Parquet(p, _, row)) = locs.get(i).filter(|_| true) {
                        if p != path {
                            break;
                        }
                        rows.push(*row);
                        i += 1;
                    }
                    match pack::read_rows(path, *first, &rows) {
                        Ok(mut events) => out.append(&mut events),
                        Err(e) => eprintln!("store: {}: {e:#}", path.display()),
                    }
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{sample, Writer};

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

    #[test]
    fn the_reader_sees_packed_and_fresh_events_as_one_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let (mut w, _) = Writer::open(dir.path()).unwrap();
        for n in 0..100 {
            w.append(sample(n)).unwrap();
        }
        let seg = w.rotate().unwrap().unwrap();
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
        let mut live = None;
        while let Ok(Msg::Event(l)) = rx.try_recv() {
            live = Some(l.entry.seq);
        }
        assert_eq!(live, Some(151));

        // packing under the reader changes where it reads, not what
        let seg = w.rotate().unwrap().unwrap();
        w.append(sample(151)).unwrap();
        pack::pack_segment(dir.path(), &seg).unwrap();
        wait_for(&store, 152);
        std::thread::sleep(Duration::from_millis(600));

        let all = Filter::default();
        let (seqs, cursor) = store.next_matches(&all, 0, 1000);
        assert_eq!(seqs, (1..=152).collect::<Vec<u64>>());
        assert_eq!(cursor, 152);
        let events = store.fetch(&seqs);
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
        let want = (0..152u64)
            .filter(|n| n % 3 == 0 && n % 4 == 0 && n % 2 == 0)
            .count();
        assert_eq!(store.next_matches(&pr, 0, 1000).0.len(), want);
        let typed = Filter {
            types: vec!["pull_request".into()],
            ..Default::default()
        };
        assert_eq!(store.next_matches(&typed, 0, 1000).0.len(), 51);
        assert_eq!(store.repo_id("O/R1"), Some(11));
        assert_eq!(store.start_since(1_796_000_000_100), 100);
    }
}
