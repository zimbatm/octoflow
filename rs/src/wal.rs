//! The write-ahead log: one directory of segment files, named by the
//! sequence of their first record. One process appends; any number read.
//!
//! record: u32 length, u32 crc32 of the body, body (little endian)
//! body:   u64 seq, i64 received_at_ms, 4 strings with a u16 length
//!         (id, event, hook_id, hook_installation), then the payload

use crate::event::Event;
use anyhow::{bail, Context, Result};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

const MAGIC: &[u8; 4] = b"OFW1";
const HEADER: u64 = 8;

pub fn wal_dir(data: &Path) -> PathBuf {
    data.join("wal")
}

pub fn parquet_dir(data: &Path) -> PathBuf {
    data.join("parquet")
}

/// The small files of the units: the position of the backup, the mark
/// of a clean stop, the refused deliveries. Like the two directories of
/// the events, the units make it at their first start and write only
/// inside it. The top directory may then belong to another user: a tool
/// that keeps the directory across boots can set its owner back while
/// the units run.
pub fn state_dir(data: &Path) -> PathBuf {
    data.join("state")
}
pub fn segment_name(first_seq: u64) -> String {
    format!("{first_seq:020}.wal")
}

pub fn parquet_name(first: u64, last: u64) -> String {
    format!("{first:020}-{last:020}.parquet")
}

/// The first sequence of every segment that the packer put aside.
pub fn list_damaged(data: &Path) -> Result<Vec<u64>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(wal_dir(data))? {
        let name = entry?.file_name();
        let first: Option<u64> = name
            .to_str()
            .and_then(|n| n.strip_suffix(".damaged"))
            .and_then(|stem| stem.parse().ok());
        out.extend(first);
    }
    Ok(out)
}

/// (first sequence, path) of every segment, oldest first.
pub fn list_segments(data: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(wal_dir(data))? {
        let path = entry?.path();
        let Some(stem) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".wal"))
        else {
            continue;
        };
        if let Ok(first) = stem.parse() {
            out.push((first, path));
        }
    }
    out.sort();
    Ok(out)
}

/// The first and the last sequence in the name of a packed file.
pub fn parse_parquet_name(name: &str) -> Option<(u64, u64)> {
    let (first, last) = name.strip_suffix(".parquet")?.split_once('-')?;
    Some((first.parse().ok()?, last.parse().ok()?))
}

/// (first, last, path) of every packed file, oldest first.
pub fn list_parquet(data: &Path) -> Result<Vec<(u64, u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(parquet_dir(data))? {
        let path = entry?.path();
        let Some(stem) = path
            .file_name()
            .and_then(|n| n.to_str())
            .filter(|n| !n.starts_with('.'))
            .and_then(|n| n.strip_suffix(".parquet"))
        else {
            continue;
        };
        if let Some((a, b)) = stem.split_once('-') {
            if let (Ok(a), Ok(b)) = (a.parse(), b.parse()) {
                out.push((a, b, path));
            }
        }
    }
    out.sort();
    Ok(out)
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    let b = &s.as_bytes()[..s.len().min(u16::MAX as usize)];
    out.extend_from_slice(&(b.len() as u16).to_le_bytes());
    out.extend_from_slice(b);
}

pub fn encode(e: &Event, out: &mut Vec<u8>) {
    let start = out.len();
    out.extend_from_slice(&[0; 8]);
    out.extend_from_slice(&e.seq.to_le_bytes());
    out.extend_from_slice(&e.received_at_ms.to_le_bytes());
    put_str(out, &e.id);
    put_str(out, &e.event);
    put_str(out, &e.hook_id);
    put_str(out, &e.hook_installation);
    out.extend_from_slice(&e.payload);
    let len = (out.len() - start - 8) as u32;
    let crc = crc32fast::hash(&out[start + 8..]);
    out[start..start + 4].copy_from_slice(&len.to_le_bytes());
    out[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
}

fn decode(body: &[u8]) -> Result<Event> {
    let mut at = 16;
    if body.len() < at {
        bail!("record body of {} bytes", body.len());
    }
    let take = |at: &mut usize| -> Result<String> {
        let end = *at + 2;
        let n =
            u16::from_le_bytes(body.get(*at..end).context("short record")?.try_into()?) as usize;
        let s = body.get(end..end + n).context("short record")?;
        *at = end + n;
        Ok(String::from_utf8_lossy(s).into_owned())
    };
    Ok(Event {
        seq: u64::from_le_bytes(body[0..8].try_into()?),
        received_at_ms: i64::from_le_bytes(body[8..16].try_into()?),
        id: take(&mut at)?,
        event: take(&mut at)?,
        hook_id: take(&mut at)?,
        hook_installation: take(&mut at)?,
        payload: body[at..].to_vec(),
    })
}

fn read_full(file: &File, buf: &mut [u8], mut offset: u64) -> std::io::Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        match file.read_at(&mut buf[done..], offset)? {
            0 => break,
            n => {
                done += n;
                offset += n as u64;
            }
        }
    }
    Ok(done)
}

// the receiver takes 25 MiB of payload; a longer record is damage
const MAX_RECORD: usize = 32 << 20;

/// The record at `offset`, and the offset of the next one. `None` when
/// the file ends before the record does: the writer has not finished it,
/// or the process died in it. An error is a record that is whole and
/// wrong.
pub fn read_record(file: &File, offset: u64) -> Result<Option<(Event, u64)>> {
    let mut head = [0u8; 8];
    if read_full(file, &mut head, offset)? < 8 {
        return Ok(None);
    }
    let len = u32::from_le_bytes(head[0..4].try_into()?) as usize;
    let crc = u32::from_le_bytes(head[4..8].try_into()?);
    if len > MAX_RECORD {
        bail!("record of {len} bytes at offset {offset}");
    }
    let mut body = vec![0u8; len];
    if read_full(file, &mut body, offset + 8)? < len {
        return Ok(None);
    }
    if crc32fast::hash(&body) != crc {
        bail!("bad checksum at offset {offset}");
    }
    Ok(Some((decode(&body)?, offset + 8 + len as u64)))
}

/// A file with the name of a segment and without its first bytes. Not
/// an error of the disk: a second read gives the same.
#[derive(Debug)]
pub struct NotASegment(pub PathBuf);

impl std::fmt::Display for NotASegment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} is not a segment", self.0.display())
    }
}

impl std::error::Error for NotASegment {}

pub fn open_segment(path: &Path) -> Result<File> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut magic = [0u8; 8];
    // a segment shorter than its header is one the writer just created
    if read_full(&file, &mut magic, 0)? == 8 && &magic[0..4] != MAGIC {
        return Err(NotASegment(path.to_path_buf()).into());
    }
    Ok(file)
}

/// Follows one segment from its start.
pub struct SegmentReader {
    pub file: File,
    pub offset: u64,
}

impl SegmentReader {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self {
            file: open_segment(path)?,
            offset: HEADER,
        })
    }

    /// The next whole record with its offset, or `None` for now.
    pub fn next(&mut self) -> Result<Option<(u64, Event)>> {
        let at = self.offset;
        Ok(read_record(&self.file, at)?.map(|(e, next)| {
            self.offset = next;
            (at, e)
        }))
    }
}

/// The records of a segment up to its end or to the first damaged one.
/// Nothing after a damaged record can be read: its length is not known.
pub struct Segment {
    pub events: Vec<Event>,
    pub damage: Option<String>,
    /// Bytes after the last whole record. In the open segment that is a
    /// record in flight. In a closed one it is the record that a stop
    /// cut, or a wrong length in front of good records.
    pub rest: u64,
}

pub fn read_segment(path: &Path) -> Result<Segment> {
    let mut r = match SegmentReader::open(path) {
        Ok(r) => r,
        // as a segment with a wrong first record: the start of the
        // receiver must not stop at it, and the packer puts it away
        Err(e) if e.is::<NotASegment>() => {
            return Ok(Segment {
                events: Vec::new(),
                damage: Some(format!("{e:#}")),
                rest: 0,
            })
        }
        Err(e) => return Err(e),
    };
    let mut events = Vec::new();
    loop {
        match r.next() {
            Ok(Some((_, e))) => events.push(e),
            Ok(None) => {
                let rest = r.file.metadata()?.len().saturating_sub(r.offset);
                return Ok(Segment {
                    events,
                    damage: None,
                    rest,
                });
            }
            // the disk could not read: that says nothing about the record
            Err(e) if e.chain().any(|cause| cause.is::<std::io::Error>()) => return Err(e),
            Err(e) => {
                return Ok(Segment {
                    events,
                    damage: Some(format!("{e:#}")),
                    rest: 0,
                })
            }
        }
    }
}

/// Sequences that a start leaves out after a stop that was not clean.
/// A power loss takes the records that the kernel had not written, and a client may
/// have seen them; their sequences must not name other events.
pub const UNCLEAN_JUMP: u64 = 1_000_000;

fn clean_marker(data: &Path) -> PathBuf {
    state_dir(data).join("clean")
}

fn lowest_path(data: &Path) -> PathBuf {
    state_dir(data).join("first.sequence")
}

/// The lowest sequence that the directory ever gave to an event. The
/// retention takes the first files away; this stays.
pub fn read_lowest(data: &Path) -> Result<u64> {
    Ok(fs::read_to_string(lowest_path(data))?.trim().parse()?)
}

pub fn write_lowest(data: &Path, seq: u64) -> Result<()> {
    let tmp = lowest_path(data).with_extension("tmp");
    fs::write(&tmp, seq.to_string())?;
    File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, lowest_path(data))?;
    File::open(state_dir(data))?.sync_all()?;
    Ok(())
}

pub struct Writer {
    data: PathBuf,
    file: File,
    path: PathBuf,
    buf: Vec<u8>,
    pub next_seq: u64,
    pub size: u64,
    pub count: u64,
    pub opened: Instant,
    /// segments that are complete and wait for the packer
    pub closed: Vec<PathBuf>,
    last_ts: i64,
    broken: bool,
}

impl Writer {
    /// Opens a new segment after everything on disk. The segments that
    /// were there are complete now; they are in `closed`.
    #[cfg(test)]
    pub fn open(data: &Path) -> Result<Self> {
        Self::open_from(data, 1)
    }

    /// As `open`. A directory with no event starts at sequence `first`:
    /// a first sequence above 1 leaves room for an import to put older
    /// events in front.
    pub fn open_from(data: &Path, first: u64) -> Result<Self> {
        fs::create_dir_all(wal_dir(data))?;
        fs::create_dir_all(parquet_dir(data))?;
        let files = list_parquet(data)?;
        let segments = list_segments(data)?;
        fs::create_dir_all(state_dir(data))?;
        // also where an older version left the mark
        let old_place = fs::remove_file(data.join("clean")).is_ok();
        if old_place {
            // gone for good, as the mark in the state directory below
            File::open(data)?.sync_all()?;
        }
        let mut clean = fs::remove_file(clean_marker(data)).is_ok() | old_place;
        let aside = list_damaged(data)?;
        let fresh = files.is_empty() && segments.is_empty() && aside.is_empty();
        // The mark is gone for good before the first delivery: if it came
        // back after a power loss, the start would trust it and give the
        // sequences of lost records to other events. Once per start, not
        // on the path of a delivery.
        File::open(state_dir(data))?.sync_all()?;
        let mut next_seq = files.last().map_or(first.max(1), |p| p.1 + 1);
        if fresh {
            // for an import: below this sequence no file was ever
            write_lowest(data, next_seq)?;
        }
        // the time never goes back, also not behind the last packed event
        // after a start with no segment
        let mut last_ts = files
            .last()
            .and_then(|f| crate::pack::read_ids(&f.2).ok())
            .and_then(|ids| ids.last().map(|row| row.1))
            .unwrap_or(0);
        let mut closed = Vec::new();
        let newest = segments.last().map(|s| s.0);
        for (first, path) in segments {
            // the name of a segment is a promise too: an empty one after
            // a jump has no record that says where the sequence is
            next_seq = next_seq.max(first);
            let segment = match read_segment(&path) {
                Ok(segment) => segment,
                // The disk cannot read it, and its packed file is there:
                // the start does not stop for a copy that is not needed.
                Err(e) if files.iter().any(|f| f.0 == first) => {
                    eprintln!("wal: {e:#}; its packed file is there, the segment is put aside");
                    fs::rename(&path, path.with_extension("damaged"))?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            // every segment here is closed: bytes after its last whole
            // record are a cut record or a wrong length
            let damaged = segment.damage.is_some() || segment.rest > 0;
            // After the bytes of the newest segment, no name says where
            // the sequence was. An older one has a segment after it.
            if segment.damage.is_some() || (segment.rest > 0 && Some(first) == newest) {
                clean = false;
            }
            // the writer makes a segment with its whole start: a shorter
            // file lost bytes, and its records with them
            if fs::metadata(&path)?.len() < HEADER {
                clean = false;
            }
            if let Some(e) = segment.events.last() {
                next_seq = next_seq.max(e.seq + 1);
                last_ts = last_ts.max(e.received_at_ms);
            }
            // a crash between the rename of the packed file and the removal
            // of its segment leaves both. Only the file of this segment
            // proves that: a later file says nothing about an earlier one.
            if files.iter().any(|f| f.0 == first) {
                // the name of that file can be from just before the crash
                File::open(parquet_dir(data))?.sync_all()?;
                if damaged {
                    // the file has the start, and the packer was to put
                    // the rest away
                    fs::rename(&path, path.with_extension("damaged"))?;
                } else {
                    fs::remove_file(&path)?;
                }
                continue;
            }
            if segment.events.is_empty() && !damaged {
                fs::remove_file(&path)?;
            } else {
                closed.push(path);
            }
        }
        // A segment that was put aside had sequences that no file has
        // now. Its name says where they began, and a segment has far
        // less than this many records.
        for first in aside {
            next_seq = next_seq.max(first + UNCLEAN_JUMP);
        }
        if !clean && !fresh {
            next_seq += UNCLEAN_JUMP;
        }
        let (file, path) = Self::create(data, next_seq)?;
        Ok(Self {
            data: data.to_path_buf(),
            file,
            path,
            buf: Vec::new(),
            next_seq,
            size: HEADER,
            count: 0,
            opened: Instant::now(),
            closed,
            last_ts,
            broken: false,
        })
    }

    fn create(data: &Path, first_seq: u64) -> Result<(File, PathBuf)> {
        let path = wal_dir(data).join(segment_name(first_seq));
        let mut file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(&path)?;
        let mut head = [0u8; 8];
        head[0..4].copy_from_slice(MAGIC);
        file.write_all(&head)?;
        // no sync, here or after an append: GitHub does not send a delivery
        // again, so a host that is down loses more than the kernel had not
        // written yet. A start after such a stop leaves sequences unused.
        Ok((file, path))
    }

    /// Appends with one write, so a reader sees a whole record or its
    /// start, never two halves of two records. The time never goes back,
    /// so the records are in the order of their time.
    pub fn append(&mut self, mut e: Event) -> Result<u64> {
        if self.broken {
            self.next_segment()?;
        }
        e.seq = self.next_seq;
        e.received_at_ms = e.received_at_ms.max(self.last_ts);
        self.buf.clear();
        encode(&e, &mut self.buf);
        if let Err(err) = self.file.write_all(&self.buf) {
            // a part of the record may be in the file, for example when
            // the disk is full. Cut it off; if that fails too, the next
            // append starts a segment, because a record after the
            // remains could not be read.
            self.broken = self.file.set_len(self.size).is_err();
            return Err(err.into());
        }
        self.last_ts = e.received_at_ms;
        self.next_seq += 1;
        self.size += self.buf.len() as u64;
        self.count += 1;
        Ok(e.seq)
    }

    /// Closes the segment and starts the next, unless it has no record.
    pub fn rotate(&mut self) -> Result<()> {
        if self.count == 0 && !self.broken {
            self.opened = Instant::now();
            return Ok(());
        }
        self.next_segment()
    }

    fn next_segment(&mut self) -> Result<()> {
        let (file, path) = Self::create(&self.data, self.next_seq)?;
        self.file = file;
        self.size = HEADER;
        self.count = 0;
        self.opened = Instant::now();
        self.broken = false;
        self.closed.push(std::mem::replace(&mut self.path, path));
        Ok(())
    }

    /// A stop after this loses nothing, and the next start knows it.
    pub fn close(&mut self) -> Result<()> {
        self.file.sync_data()?;
        fs::write(clean_marker(&self.data), b"")?;
        File::open(&self.data)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
pub fn sample(n: u64) -> Event {
    Event {
        seq: 0,
        received_at_ms: 1_796_000_000_000 + n as i64,
        id: format!("delivery-{n}"),
        event: if n.is_multiple_of(3) { "pull_request".into() } else { "check_run".into() },
        hook_id: "1".into(),
        hook_installation: "2".into(),
        payload: format!(
            r#"{{"action":"opened","n":{n},"pull_request":{{"number":{}}},"repository":{{"id":{},"full_name":"o/r{}"}},"organization":{{"login":"o","id":5}},"sender":{{"login":"u{}","id":{}}}}}"#,
            n % 4 + 1,
            n % 2 + 10,
            n % 2,
            n % 5,
            n % 5 + 100
        )
        .into_bytes(),
    }
}

#[cfg(test)]
pub fn rotated(w: &mut Writer) -> PathBuf {
    w.rotate().unwrap();
    w.closed.pop().expect("the segment had a record")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_survive_a_restart_and_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        assert!(w.closed.is_empty());
        for n in 0..10 {
            assert_eq!(w.append(sample(n)).unwrap(), n + 1);
        }
        let path = w.path.clone();
        drop(w);

        // half a record, as a process killed in a write leaves it
        let mut torn = Vec::new();
        encode(&sample(99), &mut torn);
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&torn[..torn.len() / 2])
            .unwrap();

        let segment = read_segment(&path).unwrap();
        assert_eq!(segment.events.len(), 10);
        assert!(segment.damage.is_none());
        assert_eq!(segment.events[9].id, "delivery-9");
        assert_eq!(segment.events[9].seq, 10);

        // the stop was not clean: the sequences that may be lost are left out
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.closed, vec![path]);
        assert_eq!(w.append(sample(10)).unwrap(), 11 + UNCLEAN_JUMP);
        w.close().unwrap();
        drop(w);
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.append(sample(11)).unwrap(), 12 + UNCLEAN_JUMP);
    }

    #[test]
    fn a_reader_follows_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let mut r = SegmentReader::open(&w.path).unwrap();
        assert!(r.next().unwrap().is_none());
        w.append(sample(1)).unwrap();
        assert_eq!(r.next().unwrap().unwrap().1.seq, 1);
        assert!(r.next().unwrap().is_none());
        rotated(&mut w);
        w.rotate().unwrap();
        assert!(w.closed.is_empty(), "an empty segment is not closed");
        assert_eq!(list_segments(dir.path()).unwrap().len(), 2);
    }

    #[test]
    fn the_time_of_the_records_never_goes_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(5)).unwrap();
        w.append(sample(2)).unwrap();
        let events = read_segment(&w.path).unwrap().events;
        assert_eq!(events[1].received_at_ms, events[0].received_at_ms);
    }

    #[test]
    fn a_wrong_length_keeps_the_rest_of_a_closed_segment() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let mut offsets = Vec::new();
        for n in 0..10 {
            offsets.push(w.size);
            w.append(sample(n)).unwrap();
        }
        w.close().unwrap();
        let path = w.path.clone();
        let size = w.size;
        drop(w);
        // a length below the limit that goes past the end of the file:
        // it reads as a record that is not whole yet
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(&(size as u32).to_le_bytes(), offsets[4])
            .unwrap();
        let packed = crate::pack::pack_segment(dir.path(), &path)
            .unwrap()
            .unwrap();
        assert_eq!(crate::pack::read_ids(&packed).unwrap().len(), 4);
        // the six records after it are in no packed file: the segment stays
        assert!(!path.exists());
        let kept = path.with_extension("damaged");
        assert_eq!(fs::metadata(kept).unwrap().len(), size);
    }

    #[test]
    fn a_file_that_is_no_segment_stops_neither_the_packer_nor_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..3 {
            w.append(sample(n)).unwrap();
        }
        w.close().unwrap();
        let path = w.path.clone();
        drop(w);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(b"XXXX", 0).unwrap();
        assert!(read_segment(&path).unwrap().damage.is_some());
        // the receiver starts, and gives the segment to the packer
        let w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.closed.len(), 1);
        assert_eq!(w.closed[0], path);
        drop(w);
        assert!(crate::pack::pack_segment(dir.path(), &path)
            .unwrap()
            .is_none());
        assert!(!path.exists());
        assert!(path.with_extension("damaged").exists());
        // with only that file left, the next start is not a new directory
        for (_, rest) in list_segments(dir.path()).unwrap() {
            fs::remove_file(rest).unwrap();
        }
        let w = Writer::open(dir.path()).unwrap();
        assert!(w.next_seq > UNCLEAN_JUMP, "{}", w.next_seq);
    }

    #[test]
    fn a_start_keeps_a_segment_whose_first_length_is_wrong() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..5 {
            w.append(sample(n)).unwrap();
        }
        w.close().unwrap();
        let (path, size, after) = (w.path.clone(), w.size, w.next_seq);
        drop(w);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(&(size as u32).to_le_bytes(), HEADER)
            .unwrap();
        // no record can be read, and the bytes are there
        let w = Writer::open(dir.path()).unwrap();
        assert!(path.exists());
        assert_eq!(w.closed.len(), 1);
        assert!(w.next_seq >= after + UNCLEAN_JUMP - 5, "{}", w.next_seq);
    }

    #[test]
    fn a_start_keeps_the_rest_of_a_segment_that_was_packed_in_part() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let mut offsets = Vec::new();
        for n in 0..10 {
            offsets.push(w.size);
            w.append(sample(n)).unwrap();
        }
        w.close().unwrap();
        let path = w.path.clone();
        drop(w);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(b"XXXX", offsets[4] + 40).unwrap();
        // the packer gave the file its name and stopped before the rename
        // of the segment
        let copy = dir.path().join("copy");
        fs::copy(&path, &copy).unwrap();
        crate::pack::pack_segment(dir.path(), &path).unwrap();
        fs::remove_file(path.with_extension("damaged")).unwrap();
        fs::rename(&copy, &path).unwrap();
        let w = Writer::open(dir.path()).unwrap();
        assert!(w.closed.is_empty());
        assert!(!path.exists());
        assert!(path.with_extension("damaged").exists());
    }

    #[test]
    fn a_damaged_record_ends_the_segment_and_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let mut offsets = Vec::new();
        for n in 0..10 {
            offsets.push(w.size);
            w.append(sample(n)).unwrap();
        }
        w.close().unwrap();
        let path = w.path.clone();
        drop(w);

        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(b"XXXX", offsets[4] + 40).unwrap();
        let segment = read_segment(&path).unwrap();
        assert_eq!(segment.events.len(), 4);
        assert!(segment.damage.unwrap().contains("checksum"));

        // a length that no record has must not become an allocation
        file.write_all_at(&u32::MAX.to_le_bytes(), offsets[2])
            .unwrap();
        let segment = read_segment(&path).unwrap();
        assert_eq!(segment.events.len(), 2);
        assert!(segment.damage.unwrap().contains("bytes"));

        // the stop was clean, but records are gone: their sequences stay unused
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.append(sample(10)).unwrap(), 3 + UNCLEAN_JUMP);
    }

    #[test]
    fn the_mark_of_a_clean_stop_counts_where_an_older_version_left_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.append(sample(0)).unwrap(), 1);
        w.close().unwrap();
        drop(w);
        fs::rename(clean_marker(dir.path()), dir.path().join("clean")).unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        assert_eq!(
            w.append(sample(1)).unwrap(),
            2,
            "no jump after a clean stop"
        );
        assert!(!dir.path().join("clean").exists());
    }
    #[test]
    fn a_second_unclean_start_does_not_go_back_over_the_jump() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        drop(w);
        // a start after a stop that was not clean; nothing is written
        let w = Writer::open(dir.path()).unwrap();
        let jumped = w.next_seq;
        assert_eq!(jumped, 2 + UNCLEAN_JUMP);
        drop(w);
        let mut w = Writer::open(dir.path()).unwrap();
        assert!(w.append(sample(1)).unwrap() >= jumped);
    }

    #[test]
    fn any_damage_ends_a_segment_without_a_wrong_event() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        for n in 0..40 {
            w.append(sample(n)).unwrap();
        }
        let good = read_segment(&w.path).unwrap().events;
        let bytes = fs::read(&w.path).unwrap();
        let copy = dir.path().join("copy.wal");
        // a fixed walk over the file: flip, cut, or set a run of bytes
        let mut state = 0x9e3779b97f4a7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..2000 {
            let mut damaged = bytes.clone();
            let at = 8 + (next() as usize) % (damaged.len() - 8);
            match next() % 3 {
                0 => damaged[at] ^= 1 << (next() % 8),
                1 => damaged.truncate(at),
                _ => {
                    let end = (at + 1 + (next() as usize) % 64).min(damaged.len());
                    let fill = next() as u8;
                    damaged[at..end].fill(fill);
                }
            }
            fs::write(&copy, &damaged).unwrap();
            let read = read_segment(&copy).unwrap();
            // what comes back is a start of what was written, never another event
            assert!(read.events.len() <= good.len());
            assert_eq!(read.events, good[..read.events.len()]);
        }
    }

    #[test]
    fn a_start_keeps_a_segment_that_only_a_later_file_follows() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        w.append(sample(0)).unwrap();
        let first = rotated(&mut w);
        w.append(sample(1)).unwrap();
        let second = rotated(&mut w);
        w.close().unwrap();
        drop(w);
        // the pack of the first segment failed, the second one passed
        crate::pack::pack_segment(dir.path(), &second).unwrap();

        let w = Writer::open(dir.path()).unwrap();
        assert_eq!(w.closed, vec![first.clone()]);
        assert_eq!(read_segment(&first).unwrap().events.len(), 1);
    }
}
