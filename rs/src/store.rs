//! The read side. It shares only the data directory with the writer: it
//! loads the packed files, follows the segments, and keeps one small
//! entry per event in memory.

use crate::event::{extract, is_ci_type, is_issue_type, is_pr_type, Event, Fields};
use crate::{pack, wal};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

const READS: usize = 4;
/// Replays with payloads that hold a chunk at a time, each up to about
/// `CHUNK_BYTES`: a client that reads slowly keeps its chunk in memory.
const CHUNKS: usize = 16;
pub const CHUNK_BYTES: usize = 4 << 20;

#[derive(Clone, Copy, Debug)]
pub struct Entry {
    pub seq: u64,
    pub ts: i64,
    pub org: u64,
    pub repo: u64,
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

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Thread {
    Pr,
    Issue,
    /// Only a key of the index, and no route: the events of a pull
    /// request that are of the pull request itself, without the CI events
    /// of its commits. While it has one, the number is a pull request.
    PrOwn,
}

/// What a route and its `type` parameter select. Empty `types` is all.
#[derive(Clone, Default, Debug)]
pub struct Filter {
    pub org: Option<u64>,
    pub repo: Option<u64>,
    pub user: Option<u64>,
    pub thread: Option<(Thread, u32)>,
    pub types: Vec<String>,
    /// event types that are left out
    pub not_types: Vec<String>,
    /// branch names or full refs; empty is all
    pub refs: Vec<String>,
}

struct Resolved {
    org: Option<u64>,
    repo: Option<u64>,
    types: Option<Vec<u16>>,
    not_types: Vec<u16>,
    refs: Option<Vec<u32>>,
}

impl Resolved {
    fn matches(&self, e: &Entry) -> bool {
        self.org.is_none_or(|v| v == e.org)
            && self.repo.is_none_or(|v| v == e.repo)
            && self.types.as_ref().is_none_or(|t| t.contains(&e.typ))
            && !self.not_types.contains(&e.typ)
            && self.refs.as_ref().is_none_or(|r| r.contains(&e.git_ref))
    }
}

pub struct Live {
    pub entry: Entry,
    pub event: Event,
    pub fields: Fields,
    /// the pull requests of the event: its own, or those of its commit
    pub prs: Vec<u32>,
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
    /// every organization and repository that an event had, also those
    /// whose events left the index: a route of one that is not here has
    /// no event, and no scan of the index is needed to know it
    org_ids: HashSet<u64>,
    repo_ids: HashSet<u64>,
    /// counts the times that events left the index or entered it below
    /// its end: a wipe, the retention, an import. What was read from the
    /// index before is then not what it gives now.
    generation: u64,
    /// when the directory of the packed files last changed, as the last
    /// look at its files saw it
    listed: Option<std::time::SystemTime>,
    users: HashMap<String, u64>,
    parquet: Vec<(u64, u64, PathBuf)>,
    segments: Vec<Segment>,
    bad: HashSet<PathBuf>,
    /// the sequences of the events that involve a user, rising
    by_user: HashMap<u64, Vec<u64>>,
    /// the sequences of a pull request or an issue of a repository
    threads: HashMap<(Thread, u64, u32), Vec<u64>>,
    /// the pull requests of a head commit, from their own events; a CI
    /// event that names none finds its pull requests here
    heads: HashMap<(u64, String), Vec<Link>>,
    /// the size and the time of each packed file when it was read
    stamps: HashMap<u64, Stamp>,
    user_skip: Vec<String>,
}

impl Inner {
    fn head(&self) -> u64 {
        self.entries.last().map_or(0, |e| e.seq)
    }

    /// Adds the event to the index and to the lists of its users and of
    /// its thread. Returns its entry and its pull requests.
    fn add(&mut self, seq: u64, ts: i64, event: &str, f: &Fields) -> (Entry, Vec<u32>) {
        let (org, repo, sender) = (
            f.organization_id.parse().unwrap_or(0),
            f.repository_id.parse().unwrap_or(0),
            f.sender_id.parse().unwrap_or(0),
        );
        self.org_ids.insert(org);
        self.repo_ids.insert(repo);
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
            typ: self.types.intern(event),
            git_ref,
        };
        self.entries.push(entry);

        if !self.user_skip.iter().any(|s| s == event) {
            for user in &f.users {
                self.by_user.entry(*user).or_default().push(seq);
            }
        }
        let number = f.number.min(u32::MAX as u64) as u32;
        let mut prs = Vec::new();
        if is_pr_type(event) && number > 0 {
            prs.push(number);
            self.threads
                .entry((Thread::PrOwn, repo, number))
                .or_default()
                .push(seq);
            if !f.head_sha.is_empty() {
                // with the first and the last event that says so, to take
                // the link away when those events leave the index
                let of_head = self.heads.entry((repo, f.head_sha.clone())).or_default();
                let known = of_head.iter().position(|link| link.0 == number);
                match known {
                    Some(i) => of_head[i] = (number, of_head[i].1.min(seq), of_head[i].2.max(seq)),
                    None if of_head.len() < 16 => of_head.push((number, seq, seq)),
                    None => {}
                }
            }
        } else if is_issue_type(event) && number > 0 {
            self.threads
                .entry((Thread::Issue, repo, number))
                .or_default()
                .push(seq);
        } else if is_ci_type(event) {
            // GitHub names the pull requests, unless they come from a fork;
            // then the head commit finds them
            prs = if f.prs.is_empty() {
                self.heads
                    .get(&(repo, f.head_sha.clone()))
                    .map(|links| links.iter().map(|link| link.0).collect())
                    .unwrap_or_default()
            } else {
                f.prs.clone()
            };
        }
        for n in &prs {
            self.threads
                .entry((Thread::Pr, repo, *n))
                .or_default()
                .push(seq);
        }
        (entry, prs)
    }

    /// The list of the route, when it is the route of a user or of a
    /// thread. An empty list is a route with no event yet.
    fn list(&self, f: &Filter) -> Option<&[u64]> {
        if let Some(user) = f.user {
            return Some(self.by_user.get(&user).map_or(&[], Vec::as_slice));
        }
        let (thread, number) = f.thread?;
        let key = (thread, f.repo.unwrap_or(0), number);
        Some(self.threads.get(&key).map_or(&[], Vec::as_slice))
    }

    fn entry(&self, seq: u64) -> Option<&Entry> {
        let i = self.entries.binary_search_by_key(&seq, |e| e.seq).ok()?;
        self.entries.get(i)
    }

    /// After events entered out of order.
    fn sort_lists(&mut self) {
        for list in self.by_user.values_mut().chain(self.threads.values_mut()) {
            list.sort_unstable();
            list.dedup();
        }
    }

    /// After the events of these sequence ranges left the index.
    fn drop_from_lists(&mut self, gone: &[(u64, u64)]) {
        let left = |seq: &u64| !gone.iter().any(|g| g.0 <= *seq && *seq <= g.1);
        for list in self.by_user.values_mut().chain(self.threads.values_mut()) {
            list.retain(left);
        }
        self.by_user.retain(|_, list| !list.is_empty());
        self.threads.retain(|_, list| !list.is_empty());
        // A link lives as long as an event of its pull request is left
        // between its first and its last one. The events of one head
        // commit are together in the list of the pull request.
        let gone_seq = |seq: u64| gone.iter().any(|g| g.0 <= seq && seq <= g.1);
        let threads = &self.threads;
        for ((repo, _), links) in self.heads.iter_mut() {
            links.retain_mut(|link| {
                if !gone_seq(link.1) && !gone_seq(link.2) {
                    return true;
                }
                let Some(list) = threads.get(&(Thread::Pr, *repo, link.0)) else {
                    return false;
                };
                let lo = list.partition_point(|s| *s < link.1);
                let hi = list.partition_point(|s| *s <= link.2);
                if lo >= hi {
                    return false;
                }
                (link.1, link.2) = (list[lo], list[hi - 1]);
                true
            });
        }
        self.heads.retain(|_, links| !links.is_empty());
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
        Resolved {
            org: f.org,
            repo: f.repo,
            refs: self.resolve_refs(&f.refs),
            not_types: f
                .not_types
                .iter()
                .filter_map(|n| self.types.ids.get(n).copied())
                .collect(),
            types: if f.types.is_empty() {
                None
            } else {
                Some(
                    f.types
                        .iter()
                        .filter_map(|n| self.types.ids.get(n).copied())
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

/// A pull request of a head commit, and the first and the last sequence
/// of the events that say so.
type Link = (u32, u64, u64);

type Rows = Vec<(Event, Fields)>;

/// The size, the time and the inode of a file: a file that a wipe wrote
/// again is another inode, also with the same size in the same moment.
type Stamp = Option<(u64, Option<std::time::SystemTime>, u64)>;

/// When a file last entered or left the directory of the packed files.
fn listed(data: &Path) -> Option<std::time::SystemTime> {
    std::fs::metadata(wal::parquet_dir(data))
        .ok()?
        .modified()
        .ok()
}

fn stamp(path: &Path) -> Stamp {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.len(), meta.modified().ok(), meta.ino()))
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
    user_skip: Vec<String>,
    pub tx: broadcast::Sender<Msg>,
    /// A read of stored events takes a share. Each one holds the pages
    /// that it decodes: without a bound, many clients that replay at the
    /// same time take the memory and the processors of the reader.
    pub reads: Arc<tokio::sync::Semaphore>,
    /// A replay with payloads takes one for each chunk, from before the
    /// read until the client has it all.
    pub chunks: Arc<tokio::sync::Semaphore>,
}

impl Store {
    /// Loads the packed files and starts to follow the segments.
    /// `user_skip`: event types that are on no user route, for example the
    /// CI events, whose user is a bot.
    pub fn open(data: &Path, user_skip: Vec<String>) -> Result<Arc<Self>> {
        // a reader may have the directory read-only; the receiver makes it
        let _ = std::fs::create_dir_all(wal::wal_dir(data));
        let _ = std::fs::create_dir_all(wal::parquet_dir(data));
        let store = Arc::new(Self {
            data: data.to_path_buf(),
            inner: RwLock::new(Inner {
                user_skip: user_skip.clone(),
                ..Default::default()
            }),
            user_skip,
            tx: broadcast::channel(4096).0,
            reads: Arc::new(tokio::sync::Semaphore::new(READS)),
            chunks: Arc::new(tokio::sync::Semaphore::new(CHUNKS)),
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
        let (ready, caught_up) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("tail".into())
            .spawn(move || tail.tail(Some(ready)))?;
        // ready is when the index has the log too, not only the files: a
        // reader that answers before that replays less than is on the disk
        if caught_up.recv_timeout(Duration::from_secs(120)).is_err() {
            eprintln!(
                "store: the log is not read after 2 minutes; the reader answers without its end"
            );
        }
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
                // gone from the disk, or written again by a wipe: its events
                // leave the index, and the new file enters below
                .filter(|p| {
                    !files.iter().any(|f| f.0 == p.0)
                        || inner.stamps.get(&p.0) != Some(&stamp(&p.2))
                })
                .map(|p| (p.0, p.1))
                .collect()
        };
        // A file that a wipe wrote again is read before the index
        // changes, and its rows enter under the same lock that takes the
        // old ones out. A replay never sees the index without them: it
        // would go past their sequences and not come back.
        let mut again = Vec::new();
        for (first, last, path) in &files {
            if gone.iter().any(|g| g.0 == *first) {
                let read_at = stamp(path);
                // one that cannot be read: the loop below reports it
                if let Ok(rows) = pack::read_index(path) {
                    again.push((*first, *last, path.clone(), read_at, rows));
                }
            }
        }
        let mut added = false;
        if !gone.is_empty() {
            let mut inner = self.inner.write().unwrap();
            inner.parquet.retain(|p| !gone.iter().any(|g| g.0 == p.0));
            inner
                .stamps
                .retain(|first, _| !gone.iter().any(|g| g.0 == *first));
            inner
                .entries
                .retain(|e| !gone.iter().any(|g| g.0 <= e.seq && e.seq <= g.1));
            inner.drop_from_lists(&gone);
            inner.generation += 1;
            for (first, last, path, read_at, rows) in again {
                for (i, row) in rows.iter().enumerate() {
                    if !row.event.is_empty() {
                        inner.add(first + i as u64, row.ts, &row.event, &row.fields);
                    }
                }
                let at = inner.parquet.partition_point(|p| p.0 < first);
                inner.stamps.insert(first, read_at);
                inner.parquet.insert(at, (first, last, path));
                added = true;
            }
            if added {
                inner.entries.sort_by_key(|e| e.seq);
                inner.sort_lists();
            }
            inner.entries.shrink_to_fit();
        }
        for (first, last, path) in files {
            let indexed = {
                let inner = self.inner.read().unwrap();
                if inner.parquet.iter().any(|p| p.0 == first) || inner.bad.contains(&path) {
                    continue;
                }
                inner
                    .entries
                    // its last row, not its first: the tail may have read
                    // only a part of the segment when the file came
                    .binary_search_by_key(&last, |e| e.seq)
                    .is_ok()
            };
            // a file whose events are not in the index: at the start, or a
            // segment that was packed and removed before it was followed
            // before the read: a file that is written again in between is
            // then read again at the next look
            let read_at = stamp(&path);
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
            if rows.is_empty() {
                // The file is taken as what the index has of its segment,
                // without a read. A wipe can have written it again before
                // this first look at it: then it has less than the index.
                // What was read from the index before is not sure now.
                inner.generation += 1;
            }
            for (i, row) in rows.iter().enumerate() {
                // a wiped row keeps its place in the file and is no event
                if row.event.is_empty() {
                    continue;
                }
                inner.add(first + i as u64, row.ts, &row.event, &row.fields);
                added = true;
            }
            if !rows.is_empty() && !in_order {
                inner.generation += 1;
                inner.entries.sort_by_key(|e| e.seq);
                inner.sort_lists();
                inner.entries.dedup_by_key(|e| e.seq);
            }
            let at = inner.parquet.partition_point(|p| p.0 < first);
            inner.stamps.insert(first, read_at);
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
        let (entry, prs) = inner.add(event.seq, event.received_at_ms, &event.event, &fields);
        drop(inner);
        let _ = self.tx.send(Msg::Event(Arc::new(Live {
            entry,
            event,
            fields,
            prs,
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

    fn tail(&self, mut caught_up: Option<std::sync::mpsc::Sender<()>>) {
        use std::os::unix::fs::MetadataExt;
        let mut current: Option<Following> = None;
        let mut scanned = Instant::now() - Duration::from_secs(60);
        let mut wake = watch(&self.data);
        let mut woken = false;
        loop {
            let mut progressed = Self::drain(self, &mut current);
            if !progressed && (woken || scanned.elapsed() >= Duration::from_millis(250)) {
                woken = false;
                scanned = Instant::now();
                // the segments before the files: a segment that is packed
                // and removed after this listing is in the files below
                let segments = wal::list_segments(&self.data).unwrap_or_default();
                // before the listing: a change after it is seen as one
                let seen = listed(&self.data);
                match wal::list_parquet(&self.data) {
                    Ok(files) => {
                        if self.load_parquet(files) {
                            let _ = self.tx.send(Msg::Resync);
                        }
                        self.inner.write().unwrap().listed = seen;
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
                if next.is_none() {
                    // every segment that was there is read: the index has
                    // what the disk has
                    if let Some(ready) = caught_up.take() {
                        let _ = ready.send(());
                    }
                }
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
                    Some(rx) => match rx.recv_timeout(Duration::from_secs(1)) {
                        Ok(()) => true,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => false,
                        // the watch ended: look on a timer from now on
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                            wake = None;
                            false
                        }
                    },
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

    /// Whether the index has what the packed files have: no file entered
    /// or left their directory since the reader last looked at them. A
    /// wipe writes a file again, and the reader sees it a moment later.
    pub fn settled(&self) -> bool {
        listed(&self.data) == self.inner.read().unwrap().listed
    }

    /// See `Inner::generation`.
    pub fn generation(&self) -> u64 {
        self.inner.read().unwrap().generation
    }

    /// Whether the feed of a pull request takes the comments on its
    /// number: the index has an event of the pull request itself. The
    /// first such event changes what a selection in the feed has, and
    /// can be no part of the selection.
    pub fn is_pull_request(&self, f: &Filter) -> bool {
        let Some((Thread::Pr, number)) = f.thread else {
            return false;
        };
        let own = (Thread::PrOwn, f.repo.unwrap_or(0), number);
        self.inner.read().unwrap().threads.contains_key(&own)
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

    /// Whether a new event is of the route. The lists of a user and of a
    /// pull request are not asked: the event carries both.
    pub fn matches_live(&self, f: &Filter, live: &Live) -> bool {
        let kind = live.event.event.as_str();
        let of_user = f.user.is_none_or(|u| {
            live.fields.users.contains(&u) && !self.user_skip.iter().any(|s| s == kind)
        });
        let of_thread = f.thread.is_none_or(|(thread, n)| match thread {
            Thread::Pr => live.prs.contains(&n),
            Thread::Issue => is_issue_type(kind) && live.fields.number == n as u64,
            Thread::PrOwn => false,
        });
        of_user && of_thread && self.inner.read().unwrap().resolve(f).matches(&live.entry)
    }

    /// Up to `limit` matching sequences after `after`, and the sequence
    /// that the scan reached.
    pub fn next_matches(&self, f: &Filter, after: u64, limit: usize) -> (Vec<u64>, u64) {
        let inner = self.inner.read().unwrap();
        let r = inner.resolve(f);
        let mut out = Vec::new();
        let mut take = |e: &Entry| {
            if r.matches(e) {
                out.push(e.seq);
            }
            out.len() == limit
        };
        match inner.list(f) {
            // the route of a user or of a thread has its own list
            Some(list) => {
                let start = list.partition_point(|seq| *seq <= after);
                for seq in &list[start..] {
                    if inner.entry(*seq).is_some_and(&mut take) {
                        return (out, *seq);
                    }
                }
            }
            None => {
                let start = inner.entries.partition_point(|e| e.seq <= after);
                for e in &inner.entries[start..] {
                    if take(e) {
                        return (out, e.seq);
                    }
                }
            }
        }
        (out, inner.head().max(after))
    }

    /// Up to `limit` matching sequences below `before`, the newest first.
    /// `None` when `stop` said to stop before the answer was known.
    ///
    /// For a pull request, with the comments on it. GitHub sends those as
    /// comments on the issue of the same number, and an issue and a pull
    /// request of one repository never have the same number. They are of
    /// the pull request while the index has an event of the pull request
    /// itself: without one, the number can be that of an issue.
    pub fn prev_matches(
        &self,
        f: &Filter,
        before: u64,
        limit: usize,
        stop: &dyn Fn() -> bool,
    ) -> Option<Vec<u64>> {
        // A selection that few events have goes through the whole index,
        // or through the whole list of a user. It does so in parts, and
        // the lock is free between them: the writer of new events, which
        // the streams wait for, gets its turn.
        const PART: usize = 1 << 16;
        let mut out = Vec::new();
        let mut bound = before;
        loop {
            let inner = self.inner.read().unwrap();
            let r = inner.resolve(f);
            // what no event has: the answer without a look at each entry. A
            // request for it is cheap to make and must be cheap to answer.
            let none = limit == 0
                || r.types.as_ref().is_some_and(Vec::is_empty)
                || r.refs.as_ref().is_some_and(Vec::is_empty)
                || f.org.is_some_and(|org| !inner.org_ids.contains(&org))
                || f.repo.is_some_and(|repo| !inner.repo_ids.contains(&repo));
            if none {
                return Some(out);
            }
            let Some(list) = inner.list(f) else {
                let end = inner.entries.partition_point(|e| e.seq < bound);
                let start = end.saturating_sub(PART);
                for e in inner.entries[start..end].iter().rev() {
                    if r.matches(e) {
                        out.push(e.seq);
                        if out.len() == limit {
                            return Some(out);
                        }
                    }
                }
                if start == 0 {
                    return Some(out);
                }
                bound = inner.entries[start].seq;
                drop(inner);
                if stop() {
                    return None;
                }
                continue;
            };
            // the list of a user or of a thread: the events of one of them
            let below = |list: &[u64]| list.partition_point(|seq| *seq < bound);
            let type_id = |name: &str| inner.types.ids.get(name).copied();
            let comment = type_id("issue_comment");
            let comments: &[u64] = match f.thread {
                Some((Thread::Pr, number)) if f.user.is_none() => inner
                    .threads
                    .get(&(Thread::Issue, f.repo.unwrap_or(0), number))
                    .map_or(&[], Vec::as_slice),
                _ => &[],
            };
            // The list of a pull request also has the CI events of its
            // commits: those do not say that the number is a pull request.
            let is_pr = f.thread.is_some_and(|(_, number)| {
                let own = (Thread::PrOwn, f.repo.unwrap_or(0), number);
                inner.threads.contains_key(&own)
            });
            let comments = if is_pr { comments } else { &[] };
            // the two lists rise: the newest of both is at one of the ends
            let mut events = list[..below(list)].iter().rev().peekable();
            let mut talk = comments[..below(comments)].iter().rev().peekable();
            let mut looked = 0;
            loop {
                let (seq, of_issue) = match (events.peek(), talk.peek()) {
                    (Some(e), Some(t)) if e == t => {
                        talk.next();
                        (events.next(), false)
                    }
                    (Some(e), Some(t)) if e < t => (talk.next(), true),
                    (Some(_), _) => (events.next(), false),
                    (None, _) => (talk.next(), true),
                };
                let Some(seq) = seq else {
                    return Some(out);
                };
                let wanted = inner
                    .entry(*seq)
                    // of the list of the issue only a comment
                    .filter(|e| !of_issue || Some(e.typ) == comment)
                    .is_some_and(|e| r.matches(e));
                if wanted {
                    out.push(*seq);
                    if out.len() == limit {
                        return Some(out);
                    }
                }
                looked += 1;
                if looked == PART {
                    bound = *seq;
                    break;
                }
            }
            drop(inner);
            if stop() {
                return None;
            }
        }
    }

    /// The sequence to read after, so that the last `n` matches follow.
    pub fn start_last(&self, f: &Filter, n: usize) -> u64 {
        let inner = self.inner.read().unwrap();
        if n == 0 {
            return inner.head();
        }
        let r = inner.resolve(f);
        let mut left = n;
        let mut nth = |e: &Entry| {
            if r.matches(e) {
                left -= 1;
            }
            left == 0
        };
        match inner.list(f) {
            Some(list) => {
                for seq in list.iter().rev() {
                    if inner.entry(*seq).is_some_and(&mut nth) {
                        return seq - 1;
                    }
                }
            }
            None => {
                for e in inner.entries.iter().rev() {
                    if nth(e) {
                        return e.seq - 1;
                    }
                }
            }
        }
        0
    }

    /// Where a client goes on that has seen the event `id`: after it,
    /// `Ok`. `Err` with the last sequence of the index when `id` is none
    /// that this data directory gave: the stream begins at the live end.
    /// To go on from the first event would send all that is stored, and
    /// the ids of another server are far below the first sequence here.
    ///
    /// The directory gave an id when it is not below the sequence in
    /// front of the lowest one that it ever gave, which the receiver
    /// records and an import lowers, and not far after the last event.
    /// Events that left the disk since do not change that: the stream
    /// goes on with the first event that is still there.
    ///
    /// An id a little after the last event is from another reader of
    /// the same files, when this one is some records behind. The stream
    /// waits for the events after it. "A little" is less than the
    /// sequences that a start leaves out after a crash, so an id from
    /// before a crash is in that range too, and the stream goes on with
    /// the first event after the crash.
    pub fn start_after(&self, id: u64) -> Result<u64, u64> {
        // one look at the index for the answer and for the live end
        let (first, head) = {
            let inner = self.inner.read().unwrap();
            (inner.entries.first().map(|e| e.seq), inner.head())
        };
        // a directory from before the record: the first event that is there
        let Some(lowest) = wal::read_lowest(&self.data).ok().or(first) else {
            return Err(head);
        };
        if id.saturating_add(1) >= lowest && id.saturating_sub(head) < wal::UNCLEAN_JUMP {
            Ok(id)
        } else {
            Err(head)
        }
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
    #[cfg(test)]
    pub fn fetch(&self, seqs: &[u64], payload: bool) -> Result<Rows> {
        Ok(self.fetch_some(seqs, payload, usize::MAX)?.0)
    }

    /// As `fetch`, and stops when the payloads that it holds pass
    /// `budget` bytes. Then the second value is the last sequence that
    /// it looked at: the rest of `seqs` is for the next call.
    pub fn fetch_some(
        &self,
        seqs: &[u64],
        payload: bool,
        budget: usize,
    ) -> Result<(Rows, Option<u64>)> {
        let locs: Vec<(u64, Loc)> = {
            let inner = self.inner.read().unwrap();
            seqs.iter()
                .filter_map(|&seq| {
                    let i = inner.parquet.partition_point(|p| p.1 < seq);
                    if let Some((first, _, path)) = inner.parquet.get(i).filter(|p| p.0 <= seq) {
                        let loc = Loc::Parquet(path.clone(), *first, (seq - first) as usize);
                        return Some((seq, loc));
                    }
                    let s = inner.segments.iter().rev().find(|s| s.first <= seq)?;
                    let offset = *s.offsets.get((seq - s.first) as usize)?;
                    Some((seq, Loc::Wal(s.file.clone(), offset)))
                })
                .collect()
        };
        let mut out = Vec::with_capacity(locs.len());
        let (mut i, mut held) = (0, 0);
        while i < locs.len() {
            if held > budget {
                return Ok((out, Some(locs[i - 1].0)));
            }
            match &locs[i].1 {
                Loc::Wal(file, offset) => {
                    let (mut event, _) = wal::read_record(file, *offset)?
                        .ok_or_else(|| anyhow::anyhow!("a segment is shorter than its index"))?;
                    let fields = extract(&event.event, &event.payload).unwrap_or_default();
                    if !payload {
                        event.payload = Vec::new();
                    }
                    held += event.payload.len();
                    out.push((event, fields));
                    i += 1;
                }
                Loc::Parquet(path, first, _) => {
                    // some rows of one file at a time, so that the budget
                    // is looked at between them
                    let mut rows = Vec::new();
                    while let Some((_, Loc::Parquet(p, _, row))) = locs.get(i) {
                        if p != path || (payload && rows.len() == 4) {
                            break;
                        }
                        rows.push(*row);
                        i += 1;
                    }
                    let mut read = pack::read_rows(path, *first, &rows, payload)?;
                    held += read.iter().map(|r| r.0.payload.len()).sum::<usize>();
                    out.append(&mut read);
                }
            }
        }
        Ok((out, None))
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

        let store = Store::open(dir.path(), Vec::new()).unwrap();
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
        let events = store.fetch(&seqs, true).unwrap();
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
    fn a_fetch_stops_at_its_budget_and_says_where() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..40 {
            w.append(sample(n)).unwrap();
        }
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        for n in 40..60 {
            w.append(sample(n)).unwrap();
        }
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        let seqs: Vec<u64> = (1..=60).collect();
        let one = sample(0).payload.len();

        // from the packed file and from the log, in pieces: no event
        // twice and none left out
        let (mut after, mut got) = (0, Vec::new());
        loop {
            let rest: Vec<u64> = seqs.iter().copied().filter(|s| *s > after).collect();
            let (events, stopped) = store.fetch_some(&rest, true, 5 * one).unwrap();
            assert!(events.len() <= 9, "{} events in one piece", events.len());
            got.extend(events.iter().map(|e| e.0.seq));
            match stopped {
                Some(seq) => after = seq,
                None => break,
            }
        }
        assert_eq!(got, seqs);

        // without payloads nothing counts, and the log rows have none
        let (events, stopped) = store.fetch_some(&seqs, false, 0).unwrap();
        assert_eq!((events.len(), stopped), (60, None));
        assert!(events.iter().all(|e| e.0.payload.is_empty()));
    }

    #[test]
    fn a_client_goes_on_only_from_an_id_that_this_directory_gave() {
        let dir = tempfile::tempdir().unwrap();
        // as a directory with room below its first event
        let mut w = Writer::open_from(dir.path(), 1000).unwrap();
        for n in 0..10 {
            w.append(sample(n)).unwrap();
        }
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        wait_for(&store, 1009);
        // the event in front of the first one, and any event that is there
        assert_eq!(store.start_after(999), Ok(999));
        assert_eq!(store.start_after(1004), Ok(1004));
        assert_eq!(store.start_after(1009), Ok(1009));
        // the id of another server: the live end, not all that is stored
        assert_eq!(store.start_after(0), Err(1009));
        assert_eq!(store.start_after(998), Err(1009));
        // a little after the last event: a reader that is behind another
        let jump = wal::UNCLEAN_JUMP;
        assert_eq!(store.start_after(1010), Ok(1010));
        assert_eq!(store.start_after(1009 + jump - 1), Ok(1009 + jump - 1));
        // an id that this directory never gave
        assert_eq!(store.start_after(1009 + jump), Err(1009));
        assert_eq!(store.start_after(u64::MAX), Err(1009));

        // The first files left the disk: the index begins later, and an
        // id from before that still goes on, with what is there.
        let segment = rotated(&mut w);
        pack::pack_segment(dir.path(), &segment).unwrap();
        for n in 10..14 {
            w.append(sample(n)).unwrap();
        }
        let segment = rotated(&mut w);
        pack::pack_segment(dir.path(), &segment).unwrap();
        let first = wal::list_parquet(dir.path()).unwrap().remove(0);
        std::fs::remove_file(first.2).unwrap();
        let later = Store::open(dir.path(), Vec::new()).unwrap();
        assert_eq!(later.start_after(1003), Ok(1003));
        assert_eq!(later.fetch(&[1009, 1010], false).unwrap().len(), 1);
        assert_eq!(later.start_after(998), Err(1013));
        // an import put a history below: its ids are places now
        wal::write_lowest(dir.path(), 900).unwrap();
        assert_eq!(later.start_after(950), Ok(950));
        assert_eq!(later.start_after(898), Err(1013));

        // a reader that has nothing yet waits for an id of the directory
        let young = tempfile::tempdir().unwrap();
        drop(Writer::open_from(young.path(), 5000).unwrap());
        let store = Store::open(young.path(), Vec::new()).unwrap();
        assert_eq!(store.start_after(5003), Ok(5003));
        assert_eq!(store.start_after(7), Err(0));
        // a directory with no record and no event
        let empty = tempfile::tempdir().unwrap();
        let store = Store::open(empty.path(), Vec::new()).unwrap();
        assert_eq!(store.start_after(5), Err(0));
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
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        wait_for(&store, 2);
        assert_eq!(all(&store), vec![2]);

        std::fs::rename(&hidden, &early).unwrap();
        pack::pack_segment(dir.path(), &early).unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while all(&store) != vec![1, 2] {
            assert!(Instant::now() < until, "the index has {:?}", all(&store));
            std::thread::sleep(Duration::from_millis(20));
        }
        let events = store.fetch(&[1, 2], true).unwrap();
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

        let store = Store::open(dir.path(), Vec::new()).unwrap();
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
        assert_eq!(store.fetch(&[1, 4], true).unwrap().len(), 2);
    }

    #[test]
    fn a_segment_that_the_writer_made_again_is_followed() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let store = Store::open(dir.path(), Vec::new()).unwrap();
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
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        assert_eq!(all(&store), vec![1, 2, 3, 4, 5, 6]);

        std::fs::remove_file(&files[0]).unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while all(&store) != vec![3, 4, 5, 6] {
            assert!(Instant::now() < until, "the index has {:?}", all(&store));
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(store.fetch(&[1, 3], true).unwrap().len(), 1);

        // a file that is in the index and cannot be read is an error,
        // so a replay does not go past its events
        std::fs::write(&files[1], b"not a parquet file").unwrap();
        assert!(store.fetch(&[3], true).is_err());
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
        let store = Store::open(dir.path(), Vec::new()).unwrap();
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
    fn a_ci_event_is_on_the_route_of_its_pull_request() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let event = |kind: &str, payload: &str| Event {
            event: kind.into(),
            payload: payload.as_bytes().to_vec(),
            ..sample(0)
        };
        let repo = r#""repository":{"id":7,"full_name":"o/r"}"#;
        // 1: a pull request from a fork, with its head commit
        w.append(event("pull_request", &format!(r#"{{{repo},"sender":{{"id":2}},"pull_request":{{"number":5,"user":{{"id":3}},"head":{{"sha":"abc"}}}}}}"#))).unwrap();
        // 2: a CI event of that commit; GitHub names no pull request for a fork
        w.append(event("check_run", &format!(r#"{{{repo},"sender":{{"id":9}},"check_run":{{"head_sha":"abc","pull_requests":[]}}}}"#))).unwrap();
        // 3: a CI event that names its pull request
        w.append(event("workflow_run", &format!(r#"{{{repo},"sender":{{"id":9}},"workflow_run":{{"head_sha":"zzz","pull_requests":[{{"number":5}}]}}}}"#))).unwrap();
        // 4: a CI event of another commit, and 5: of another repository
        w.append(event("status", &format!(r#"{{{repo},"sha":"other"}}"#)))
            .unwrap();
        w.append(event(
            "check_run",
            r#"{"repository":{"id":8},"check_run":{"head_sha":"abc"}}"#,
        ))
        .unwrap();
        // packed: the links must come back from the file
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        // 6: after the file, from the segment
        w.append(event("status", &format!(r#"{{{repo},"sha":"abc"}}"#)))
            .unwrap();
        let store = Store::open(dir.path(), vec!["check_run".into()]).unwrap();
        wait_for(&store, 6);

        let pr = Filter {
            repo: Some(7),
            thread: Some((Thread::Pr, 5)),
            ..Default::default()
        };
        assert_eq!(store.next_matches(&pr, 0, 100).0, vec![1, 2, 3, 6]);
        assert_eq!(store.start_last(&pr, 2), 2);
        let checks = Filter {
            types: vec!["check_run".into()],
            ..pr.clone()
        };
        assert_eq!(store.next_matches(&checks, 0, 100).0, vec![2]);

        // the author is on the route of the user, and a type that is
        // skipped is on none
        let user = |id| Filter {
            user: Some(id),
            ..Default::default()
        };
        assert_eq!(store.next_matches(&user(3), 0, 100).0, vec![1]);
        assert_eq!(store.next_matches(&user(9), 0, 100).0, vec![3]);
        assert_eq!(store.next_matches(&user(4), 0, 100).0, Vec::<u64>::new());
    }

    #[test]
    fn a_wiped_event_leaves_the_index_of_a_running_reader() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..4 {
            w.append(sample(n)).unwrap();
        }
        let seg = rotated(&mut w);
        let file = pack::pack_segment(dir.path(), &seg).unwrap().unwrap();
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        assert_eq!(all(&store), vec![1, 2, 3, 4]);
        let user = Filter {
            user: Some(102),
            ..Default::default()
        };
        assert_eq!(store.next_matches(&user, 0, 10).0, vec![3]);

        let generation = store.generation();
        // what a wipe does: the same file again, with one row blank
        let mut events: Vec<Event> = pack::read_file(&file, 1)
            .unwrap()
            .into_iter()
            .map(|r| r.0)
            .collect();
        events[2] = pack::wiped(&events[2]);
        std::thread::sleep(Duration::from_millis(20));
        pack::write_file(&wal::parquet_dir(dir.path()), &events).unwrap();

        let until = Instant::now() + Duration::from_secs(10);
        while all(&store) != vec![1, 2, 4] {
            assert!(Instant::now() < until, "the index has {:?}", all(&store));
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(store.next_matches(&user, 0, 10).0, Vec::<u64>::new());
        // what was read from the index before is not what it gives now
        assert!(store.generation() > generation);
        assert_eq!(store.fetch(&[1, 2, 4], true).unwrap().len(), 3);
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
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        assert_eq!(all(&store), vec![1]);
    }

    #[test]
    fn the_newest_matches_come_first_and_stop_below_the_bound() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..40 {
            w.append(sample(n)).unwrap();
        }
        let store = Store::open(dir.path(), Vec::new()).unwrap();
        wait_for(&store, 40);

        let all = Filter::default();
        assert_eq!(
            store.prev_matches(&all, u64::MAX, 5, &|| false).unwrap(),
            [40, 39, 38, 37, 36]
        );
        assert_eq!(
            store.prev_matches(&all, 36, 3, &|| false).unwrap(),
            [35, 34, 33]
        );
        assert!(store
            .prev_matches(&all, 1, 3, &|| false)
            .unwrap()
            .is_empty());
        assert!(store
            .prev_matches(&all, u64::MAX, 0, &|| false)
            .unwrap()
            .is_empty());

        // page by page it is what the forward scan gives, the other way
        let pull_requests = Filter {
            types: vec!["pull_request".into()],
            ..Default::default()
        };
        let no_ci = Filter {
            not_types: vec!["check_run".into()],
            ..Default::default()
        };
        let of_repo = Filter {
            repo: Some(10),
            ..pull_requests.clone()
        };
        let thread = Filter {
            repo: Some(10),
            thread: Some((Thread::Pr, 1)),
            ..Default::default()
        };
        let user = Filter {
            user: Some(100),
            ..Default::default()
        };
        for f in [&all, &pull_requests, &no_ci, &of_repo, &thread, &user] {
            let mut forward = store.next_matches(f, 0, 1000).0;
            forward.reverse();
            let (mut back, mut before) = (Vec::new(), u64::MAX);
            loop {
                let page = store.prev_matches(f, before, 3, &|| false).unwrap();
                let Some(&oldest) = page.last() else {
                    break;
                };
                before = oldest;
                back.extend(page);
            }
            assert!(!back.is_empty(), "{f:?}");
            assert_eq!(back, forward, "{f:?}");
        }
        assert_eq!(
            store
                .prev_matches(&no_ci, u64::MAX, 100, &|| false)
                .unwrap(),
            store
                .prev_matches(&pull_requests, u64::MAX, 100, &|| false)
                .unwrap()
        );

        // what no event has, without a look at each entry
        for none in [
            Filter {
                repo: Some(999),
                ..Default::default()
            },
            Filter {
                org: Some(999),
                ..Default::default()
            },
            Filter {
                types: vec!["release".into()],
                ..Default::default()
            },
            Filter {
                refs: vec!["no-such-branch".into()],
                ..Default::default()
            },
        ] {
            assert!(
                store
                    .prev_matches(&none, u64::MAX, 5, &|| false)
                    .unwrap()
                    .is_empty(),
                "{none:?}"
            );
        }
        assert_eq!(store.generation(), 0);
    }
}
