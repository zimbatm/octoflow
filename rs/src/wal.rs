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

pub fn segment_name(first_seq: u64) -> String {
    format!("{first_seq:020}.wal")
}

pub fn parquet_name(first: u64, last: u64) -> String {
    format!("{first:020}-{last:020}.parquet")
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

/// The record at `offset`, and the offset of the next one. `None` when
/// the file ends before the record does: the writer has not finished it,
/// or the process died in it.
pub fn read_record(file: &File, offset: u64) -> Result<Option<(Event, u64)>> {
    let mut head = [0u8; 8];
    if read_full(file, &mut head, offset)? < 8 {
        return Ok(None);
    }
    let len = u32::from_le_bytes(head[0..4].try_into()?) as usize;
    let crc = u32::from_le_bytes(head[4..8].try_into()?);
    let mut body = vec![0u8; len];
    if read_full(file, &mut body, offset + 8)? < len {
        return Ok(None);
    }
    if crc32fast::hash(&body) != crc {
        bail!("bad checksum at offset {offset}");
    }
    Ok(Some((decode(&body)?, offset + 8 + len as u64)))
}

pub fn open_segment(path: &Path) -> Result<File> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut magic = [0u8; 8];
    // a segment shorter than its header is one the writer just created
    if read_full(&file, &mut magic, 0)? == 8 && &magic[0..4] != MAGIC {
        bail!("{} is not a segment", path.display());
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

/// Every whole record of a segment. A torn or corrupt tail ends the list.
pub fn read_segment(path: &Path) -> Result<Vec<Event>> {
    let mut r = SegmentReader::open(path)?;
    let mut out = Vec::new();
    loop {
        match r.next() {
            Ok(Some((_, e))) => out.push(e),
            Ok(None) => break,
            Err(e) => {
                eprintln!("wal: {} ends at offset {}: {e:#}", path.display(), r.offset);
                break;
            }
        }
    }
    Ok(out)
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
    dirty: bool,
}

impl Writer {
    /// Opens a new segment after everything on disk. Returns the segments
    /// that were there: they are complete now and can be packed.
    pub fn open(data: &Path) -> Result<(Self, Vec<PathBuf>)> {
        fs::create_dir_all(wal_dir(data))?;
        fs::create_dir_all(parquet_dir(data))?;
        let packed = list_parquet(data)?.last().map(|p| p.1);
        let mut next_seq = packed.map_or(1, |l| l + 1);
        let mut closed = Vec::new();
        for (first, path) in list_segments(data)? {
            // a crash between the rename of the packed file and the removal
            // of its segment leaves both.
            if packed.is_some_and(|l| first <= l) {
                fs::remove_file(&path)?;
                continue;
            }
            let events = read_segment(&path)?;
            match events.last() {
                Some(e) => {
                    next_seq = next_seq.max(e.seq + 1);
                    closed.push(path);
                }
                None => fs::remove_file(&path)?,
            }
        }
        let (file, path) = Self::create(data, next_seq)?;
        let w = Self {
            data: data.to_path_buf(),
            file,
            path,
            buf: Vec::new(),
            next_seq,
            size: HEADER,
            count: 0,
            opened: Instant::now(),
            dirty: false,
        };
        Ok((w, closed))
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
        file.sync_all()?;
        File::open(wal_dir(data))?.sync_all()?;
        Ok((file, path))
    }

    /// Appends with one write, so a reader sees a whole record or its
    /// start, never two halves of two records.
    pub fn append(&mut self, mut e: Event) -> Result<u64> {
        e.seq = self.next_seq;
        self.buf.clear();
        encode(&e, &mut self.buf);
        self.file.write_all(&self.buf)?;
        self.next_seq += 1;
        self.size += self.buf.len() as u64;
        self.count += 1;
        self.dirty = true;
        Ok(e.seq)
    }

    pub fn sync(&mut self) -> Result<()> {
        if self.dirty {
            self.file.sync_data()?;
            self.dirty = false;
        }
        Ok(())
    }

    /// Closes the segment and starts the next. Returns the closed one,
    /// or `None` when it had no record.
    pub fn rotate(&mut self) -> Result<Option<PathBuf>> {
        if self.count == 0 {
            self.opened = Instant::now();
            return Ok(None);
        }
        self.sync()?;
        let (file, path) = Self::create(&self.data, self.next_seq)?;
        self.file = file;
        self.size = HEADER;
        self.count = 0;
        self.opened = Instant::now();
        Ok(Some(std::mem::replace(&mut self.path, path)))
    }
}

#[cfg(test)]
pub fn sample(n: u64) -> Event {
    Event {
        seq: 0,
        received_at_ms: 1_796_000_000_000 + n as i64,
        id: format!("delivery-{n}"),
        event: if n % 3 == 0 { "pull_request".into() } else { "check_run".into() },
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
mod tests {
    use super::*;

    #[test]
    fn records_survive_a_restart_and_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (mut w, closed) = Writer::open(dir.path()).unwrap();
        assert!(closed.is_empty());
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

        let events = read_segment(&path).unwrap();
        assert_eq!(events.len(), 10);
        assert_eq!(events[9].id, "delivery-9");
        assert_eq!(events[9].seq, 10);

        let (mut w, closed) = Writer::open(dir.path()).unwrap();
        assert_eq!(closed, vec![path]);
        assert_eq!(w.append(sample(10)).unwrap(), 11);
    }

    #[test]
    fn a_reader_follows_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let (mut w, _) = Writer::open(dir.path()).unwrap();
        let mut r = SegmentReader::open(&w.path).unwrap();
        assert!(r.next().unwrap().is_none());
        w.append(sample(1)).unwrap();
        assert_eq!(r.next().unwrap().unwrap().1.seq, 1);
        assert!(r.next().unwrap().is_none());
        assert!(w.rotate().unwrap().is_some());
        assert!(w.rotate().unwrap().is_none());
        assert_eq!(list_segments(dir.path()).unwrap().len(), 2);
    }
}
