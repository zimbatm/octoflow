//! Packed files: the Parquet schema of the S3 archive, plus `number`.
//! The sequence of a row is the first sequence in the file name plus the
//! row number.

use crate::event::{extract, Event, Fields};
use crate::wal;
use anyhow::{Context, Result};
use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::arrow::arrow_reader::{
    ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const STRINGS: [&str; 4] = ["id", "event", "hook_id", "hook_installation"];
const AFTER: [&str; 9] = [
    "payload",
    "repository",
    "organization",
    "sender",
    "action",
    "organization_id",
    "repository_id",
    "sender_id",
    "metadata",
];

pub fn schema() -> SchemaRef {
    let mut fields: Vec<Field> = STRINGS
        .iter()
        .map(|n| Field::new(*n, DataType::Utf8, false))
        .collect();
    fields.push(Field::new(
        "received_at",
        DataType::Timestamp(TimeUnit::Millisecond, None),
        false,
    ));
    fields.extend(AFTER.iter().map(|n| Field::new(*n, DataType::Utf8, false)));
    fields.push(Field::new("number", DataType::Int64, false));
    fields.push(Field::new("ref", DataType::Utf8, false));
    // lists as text, "1,2,3": a reader of the file needs no list type
    for name in ["users", "head_sha", "prs"] {
        fields.push(Field::new(name, DataType::Utf8, false));
    }
    Arc::new(Schema::new(fields))
}

fn props() -> WriterProperties {
    let mut b = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        // a replay reads whole row groups; small ones keep it cheap
        .set_max_row_group_row_count(Some(1024))
        .set_data_page_size_limit(1 << 20);
    for col in ["payload", "metadata"] {
        let path = ColumnPath::from(col);
        b = b
            .set_column_statistics_enabled(path.clone(), EnabledStatistics::None)
            .set_column_dictionary_enabled(path, false);
    }
    b.build()
}

/// Writes a packed file in parts, so that a segment of any size takes
/// the memory of one part. The file gets its name, which has its last
/// sequence, when it is complete.
pub struct FileWriter {
    writer: ArrowWriter<File>,
    dir: PathBuf,
    tmp: PathBuf,
    span: Option<(u64, u64)>,
}

impl FileWriter {
    pub fn create(dir: &Path) -> Result<Self> {
        // one packer per directory, and a wipe that runs beside it
        let tmp = dir.join(format!(".tmp-{}.parquet", std::process::id()));
        let writer = ArrowWriter::try_new(File::create(&tmp)?, schema(), Some(props()))?;
        Ok(Self {
            writer,
            dir: dir.to_path_buf(),
            tmp,
            span: None,
        })
    }

    /// Adds the events, which follow those of the call before. Events
    /// whose payload is not JSON get empty routing fields: the receiver
    /// refuses those, so this is a file from another writer.
    pub fn write(&mut self, events: &[Event]) -> Result<()> {
        let (Some(first), Some(last)) = (events.first(), events.last()) else {
            return Ok(());
        };
        self.span = Some((self.span.map_or(first.seq, |s| s.0), last.seq));
        let fields: Vec<Fields> = events
            .iter()
            .map(|e| extract(&e.event, &e.payload).unwrap_or_default())
            .collect();
        fn text<'a>(n: usize, f: impl Fn(usize) -> &'a str) -> ArrayRef {
            Arc::new(StringArray::from_iter_values((0..n).map(f)))
        }
        let lists: Vec<(String, String)> = fields
            .iter()
            .map(|f| (joined(&f.users), joined(&f.prs)))
            .collect();
        let payloads: Vec<std::borrow::Cow<str>> = events
            .iter()
            .map(|e| String::from_utf8_lossy(&e.payload))
            .collect();
        let columns: Vec<ArrayRef> = vec![
            text(events.len(), |i| &events[i].id),
            text(events.len(), |i| &events[i].event),
            text(events.len(), |i| &events[i].hook_id),
            text(events.len(), |i| &events[i].hook_installation),
            Arc::new(TimestampMillisecondArray::from_iter_values(
                events.iter().map(|e| e.received_at_ms),
            )),
            text(events.len(), |i| &payloads[i]),
            text(events.len(), |i| &fields[i].repository),
            text(events.len(), |i| &fields[i].organization),
            text(events.len(), |i| &fields[i].sender),
            text(events.len(), |i| &fields[i].action),
            text(events.len(), |i| &fields[i].organization_id),
            text(events.len(), |i| &fields[i].repository_id),
            text(events.len(), |i| &fields[i].sender_id),
            text(events.len(), |_| ""),
            Arc::new(Int64Array::from_iter_values(
                fields.iter().map(|f| f.number as i64),
            )),
            text(events.len(), |i| &fields[i].git_ref),
            text(events.len(), |i| &lists[i].0),
            text(events.len(), |i| &fields[i].head_sha),
            text(events.len(), |i| &lists[i].1),
        ];
        self.writer
            .write(&RecordBatch::try_new(schema(), columns)?)?;
        // the writer keeps a row group in memory until it has its rows;
        // with large payloads that is too much
        if self.writer.in_progress_size() > PART_BYTES {
            self.writer.flush()?;
        }
        Ok(())
    }

    /// Makes the file durable under its temporary name, and says which
    /// name it gets. `None` when no event was written. For a caller that
    /// has something to do between the two, as a wipe has.
    pub fn finish_unnamed(self) -> Result<Option<(PathBuf, PathBuf)>> {
        let Some((first, last)) = self.span else {
            drop(self.writer);
            fs::remove_file(&self.tmp)?;
            return Ok(None);
        };
        self.writer.into_inner()?.sync_all()?;
        Ok(Some((
            self.tmp,
            self.dir.join(wal::parquet_name(first, last)),
        )))
    }

    /// Makes the file durable and gives it its name. `None` when no
    /// event was written.
    pub fn finish(self) -> Result<Option<PathBuf>> {
        let dir = self.dir.clone();
        let Some((tmp, path)) = self.finish_unnamed()? else {
            return Ok(None);
        };
        fs::rename(&tmp, &path)?;
        File::open(&dir)?.sync_all()?;
        Ok(Some(path))
    }
}

/// The payload bytes that the packer holds at once.
const PART_BYTES: usize = 8 << 20;

/// Writes the events as one file, atomically.
#[cfg(test)]
pub fn write_file(dir: &Path, events: &[Event]) -> Result<PathBuf> {
    let mut writer = FileWriter::create(dir)?;
    writer.write(events)?;
    writer.finish()?.context("no event to pack")
}

/// Packs one closed segment and removes it. The packed file is durable
/// before the segment goes. A segment with a damaged record is kept
/// under another name: its readable start is packed, and the rest may
/// still be worth a look.
///
/// So is a segment with bytes after its last whole record. That is the
/// record that a stop cut, or a wrong length in front of good records:
/// the two look the same, so the bytes stay.
pub fn pack_segment(data: &Path, segment: &Path) -> Result<Option<PathBuf>> {
    let mut reader = match wal::SegmentReader::open(segment) {
        Ok(reader) => reader,
        // a second try would find the same, and the segments after
        // this one wait behind it
        Err(e) if e.is::<wal::NotASegment>() => {
            let kept = segment.with_extension("damaged");
            fs::rename(segment, &kept)?;
            eprintln!("pack: {e:#}; kept as {}", kept.display());
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    let mut writer = FileWriter::create(&wal::parquet_dir(data))?;
    let mut part: Vec<Event> = Vec::new();
    let (mut bytes, mut packed) = (0, 0);
    let damage = loop {
        match reader.next() {
            Ok(Some((_, event))) => {
                bytes += event.payload.len();
                part.push(event);
                if bytes >= PART_BYTES || part.len() >= 1024 {
                    writer.write(&part)?;
                    packed += part.len();
                    part.clear();
                    bytes = 0;
                }
            }
            Ok(None) => break None,
            // The disk could not read: the segment stays as it is, and
            // the next try packs it. Only a record that is there and
            // wrong is damage.
            Err(e) if e.chain().any(|cause| cause.is::<std::io::Error>()) => return Err(e),
            Err(e) => break Some(format!("{e:#}")),
        }
    };
    let size = reader.file.metadata()?.len();
    let damage = damage.or_else(|| {
        (reader.offset < size).then(|| {
            format!(
                "{} bytes after the last whole record at offset {}",
                size - reader.offset,
                reader.offset
            )
        })
    });
    writer.write(&part)?;
    packed += part.len();
    let out = match writer.finish_unnamed()? {
        None => None,
        Some((tmp, named)) => {
            if named.exists() {
                // Packed before, and the segment stayed. That file is
                // the truth: a wipe can have changed it since.
                fs::remove_file(&tmp)?;
            } else {
                fs::rename(&tmp, &named)?;
            }
            // also for the file that was there: the run that made it
            // can have stopped before this, and the segment goes next
            File::open(wal::parquet_dir(data))?.sync_all()?;
            Some(named)
        }
    };
    match damage {
        None => fs::remove_file(segment)?,
        Some(why) => {
            let kept = segment.with_extension("damaged");
            fs::rename(segment, &kept)?;
            eprintln!(
                "pack: {why} in {}; {packed} records before it are packed, and the file is kept",
                kept.display()
            );
        }
    }
    Ok(out)
}

fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .with_context(|| format!("no column {name}"))?
        .as_any()
        .downcast_ref()
        .with_context(|| format!("column {name} is not a string"))
}

fn times(batch: &RecordBatch) -> Result<Vec<i64>> {
    let col = batch
        .column_by_name("received_at")
        .context("no column received_at")?;
    if let Some(a) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return Ok(a.values().to_vec());
    }
    // the Go writer declares the column as INT64 with a converted type
    let a = col
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("received_at is not a time")?;
    Ok(a.values().to_vec())
}

fn joined<T: ToString>(list: &[T]) -> String {
    list.iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn split<T: std::str::FromStr>(text: &str) -> Vec<T> {
    text.split(',').filter_map(|p| p.parse().ok()).collect()
}

/// A column that files of an older version do not have.
fn optional<'a>(batch: &'a RecordBatch, name: &str) -> Option<&'a StringArray> {
    batch.column_by_name(name)?.as_any().downcast_ref()
}

fn refs(batch: &RecordBatch) -> Option<&StringArray> {
    batch.column_by_name("ref")?.as_any().downcast_ref()
}

fn numbers(batch: &RecordBatch) -> Option<&Int64Array> {
    batch.column_by_name("number")?.as_any().downcast_ref()
}

/// The delivery id and the time of each row of a packed file, in order.
pub fn read_ids(path: &Path) -> Result<Vec<(String, i64)>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    let mask = ProjectionMask::columns(builder.parquet_schema(), ["id", "received_at"]);
    let mut out = Vec::new();
    for batch in builder
        .with_projection(mask)
        .with_batch_size(8192)
        .build()?
    {
        let batch = batch?;
        let ts = times(&batch)?;
        out.extend(
            strings(&batch, "id")?
                .iter()
                .flatten()
                .map(str::to_string)
                .zip(ts),
        );
    }
    Ok(out)
}

/// One row of a packed file without its payload.
pub struct IndexRow {
    pub ts: i64,
    pub event: String,
    pub fields: Fields,
}

pub fn read_index(path: &Path) -> Result<Vec<IndexRow>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    let keep: Vec<&str> = builder
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| {
            !matches!(
                *n,
                "payload" | "metadata" | "id" | "hook_id" | "hook_installation"
            )
        })
        .collect();
    let mask = ProjectionMask::columns(builder.parquet_schema(), keep.iter().copied());
    let mut out = Vec::new();
    for batch in builder
        .with_projection(mask)
        .with_batch_size(8192)
        .build()?
    {
        let batch = batch?;
        let ts = times(&batch)?;
        let number = numbers(&batch);
        let git_ref = refs(&batch);
        let (users, head_sha, prs) = (
            optional(&batch, "users"),
            optional(&batch, "head_sha"),
            optional(&batch, "prs"),
        );
        let (event, action) = (strings(&batch, "event")?, strings(&batch, "action")?);
        let (repo, org, sender) = (
            strings(&batch, "repository")?,
            strings(&batch, "organization")?,
            strings(&batch, "sender")?,
        );
        let (repo_id, org_id, sender_id) = (
            strings(&batch, "repository_id")?,
            strings(&batch, "organization_id")?,
            strings(&batch, "sender_id")?,
        );
        for (i, &time) in ts.iter().enumerate() {
            out.push(IndexRow {
                ts: time,
                event: event.value(i).to_string(),
                fields: Fields {
                    action: action.value(i).to_string(),
                    repository: repo.value(i).to_string(),
                    repository_id: repo_id.value(i).to_string(),
                    organization: org.value(i).to_string(),
                    organization_id: org_id.value(i).to_string(),
                    sender: sender.value(i).to_string(),
                    sender_id: sender_id.value(i).to_string(),
                    number: number.map_or(0, |n| n.value(i) as u64),
                    git_ref: git_ref.map_or(String::new(), |r| r.value(i).to_string()),
                    users: users.map_or(Vec::new(), |c| split(c.value(i))),
                    head_sha: head_sha.map_or(String::new(), |c| c.value(i).to_string()),
                    prs: prs.map_or(Vec::new(), |c| split(c.value(i))),
                },
            });
        }
    }
    Ok(out)
}

/// The rows at the given positions, which must rise.
pub fn read_rows(
    path: &Path,
    first_seq: u64,
    rows: &[usize],
    payload: bool,
) -> Result<Vec<(Event, Fields)>> {
    let mut out = Vec::with_capacity(rows.len());
    scan_columns(path, Some(rows), payload, &mut |row, mut e, f| {
        e.seq = first_seq + row as u64;
        out.push((e, f));
        Ok(())
    })?;
    Ok(out)
}

/// Calls `each` with the row number and the event, for the given rows
/// or for all. One batch is in memory at a time. A file of the archive
/// has no sequence, so the event comes with sequence 0.
pub fn scan(
    path: &Path,
    rows: Option<&[usize]>,
    each: &mut dyn FnMut(usize, Event, Fields) -> Result<()>,
) -> Result<()> {
    scan_columns(path, rows, true, each)
}

/// As `scan`. Without `payload` the events come with an empty payload,
/// and the file is read without its largest column.
pub fn scan_columns(
    path: &Path,
    rows: Option<&[usize]>,
    payload: bool,
    each: &mut dyn FnMut(usize, Event, Fields) -> Result<()>,
) -> Result<()> {
    // with the page index a read of some rows takes the pages of those
    // rows, and not the row group
    let policy = if rows.is_some() {
        PageIndexPolicy::Optional
    } else {
        PageIndexPolicy::Skip
    };
    let options = ArrowReaderOptions::new().with_page_index_policy(policy);
    let mut builder =
        ParquetRecordBatchReaderBuilder::try_new_with_options(File::open(path)?, options)?
            .with_batch_size(256);
    if !payload {
        let schema = builder.parquet_schema();
        let keep: Vec<usize> = (0..schema.num_columns())
            .filter(|i| schema.column(*i).name() != "payload")
            .collect();
        let mask = ProjectionMask::leaves(schema, keep);
        builder = builder.with_projection(mask);
    }
    if let Some(rows) = rows {
        let mut selectors = Vec::new();
        let mut at = 0;
        for &row in rows {
            if row > at {
                selectors.push(RowSelector::skip(row - at));
            }
            selectors.push(RowSelector::select(1));
            at = row + 1;
        }
        builder = builder.with_row_selection(RowSelection::from(selectors));
    }
    let mut done = 0;
    for batch in builder.build()? {
        let batch = batch?;
        let ts = times(&batch)?;
        let number = numbers(&batch);
        let git_ref = refs(&batch);
        let (users, head_sha, prs) = (
            optional(&batch, "users"),
            optional(&batch, "head_sha"),
            optional(&batch, "prs"),
        );
        let s = |name| strings(&batch, name);
        let (id, event, hook, inst, payload) = (
            s("id")?,
            s("event")?,
            s("hook_id")?,
            s("hook_installation")?,
            optional(&batch, "payload"),
        );
        let (repo, org, sender, action) = (
            s("repository")?,
            s("organization")?,
            s("sender")?,
            s("action")?,
        );
        let (org_id, repo_id, sender_id) =
            (s("organization_id")?, s("repository_id")?, s("sender_id")?);
        for (i, &time) in ts.iter().enumerate() {
            let e = Event {
                seq: 0,
                received_at_ms: time,
                id: id.value(i).to_string(),
                event: event.value(i).to_string(),
                hook_id: hook.value(i).to_string(),
                hook_installation: inst.value(i).to_string(),
                payload: payload.map_or(Vec::new(), |p| p.value(i).as_bytes().to_vec()),
            };
            let f = Fields {
                action: action.value(i).to_string(),
                repository: repo.value(i).to_string(),
                repository_id: repo_id.value(i).to_string(),
                organization: org.value(i).to_string(),
                organization_id: org_id.value(i).to_string(),
                sender: sender.value(i).to_string(),
                sender_id: sender_id.value(i).to_string(),
                number: number.map_or(0, |n| n.value(i) as u64),
                git_ref: git_ref.map_or(String::new(), |r| r.value(i).to_string()),
                users: users.map_or(Vec::new(), |c| split(c.value(i))),
                head_sha: head_sha.map_or(String::new(), |c| c.value(i).to_string()),
                prs: prs.map_or(Vec::new(), |c| split(c.value(i))),
            };
            each(rows.map_or(done, |r| r[done]), e, f)?;
            done += 1;
        }
    }
    Ok(())
}

/// Every row of a packed file, with the sequence that its place gives it.
pub fn read_file(path: &Path, first_seq: u64) -> Result<Vec<(Event, Fields)>> {
    let mut out = Vec::new();
    scan(path, None, &mut |row, mut e, f| {
        e.seq = first_seq + row as u64;
        out.push((e, f));
        Ok(())
    })?;
    Ok(out)
}

/// A row whose event was wiped: its place stays, so the sequences of
/// the rows after it stay too.
pub fn is_wiped(e: &Event) -> bool {
    e.event.is_empty()
}

pub fn wiped(e: &Event) -> Event {
    Event {
        seq: e.seq,
        received_at_ms: e.received_at_ms,
        id: String::new(),
        event: String::new(),
        hook_id: String::new(),
        hook_installation: String::new(),
        payload: b"{}".to_vec(),
    }
}

/// The file of one day for a public dataset: the columns of the daily
/// file that the Go services wrote before, in their order, and nothing
/// else: the files of both are one series.
pub struct DailyWriter {
    writer: ArrowWriter<File>,
    schema: SchemaRef,
    rows: usize,
}

impl DailyWriter {
    pub fn create(path: &Path) -> Result<Self> {
        let all = schema();
        // the first 14 columns are those of the archive; the rest is for
        // the index of this program
        let schema: SchemaRef = Arc::new(Schema::new(all.fields()[..14].to_vec()));
        let mut props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
            .set_max_row_group_row_count(None)
            .set_data_page_size_limit(1 << 20);
        for col in ["payload", "metadata"] {
            let path = ColumnPath::from(col);
            props = props
                .set_column_statistics_enabled(path.clone(), EnabledStatistics::None)
                .set_column_dictionary_enabled(path, false);
        }
        let writer =
            ArrowWriter::try_new(File::create(path)?, schema.clone(), Some(props.build()))?;
        Ok(Self {
            writer,
            schema,
            rows: 0,
        })
    }

    /// Writes the rows as one row group.
    pub fn group(&mut self, rows: &[(Event, Fields)]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let text = |f: &dyn Fn(&(Event, Fields)) -> &str| -> ArrayRef {
            Arc::new(StringArray::from_iter_values(rows.iter().map(f)))
        };
        let payloads: Vec<std::borrow::Cow<str>> = rows
            .iter()
            .map(|r| String::from_utf8_lossy(&r.0.payload))
            .collect();
        let columns: Vec<ArrayRef> = vec![
            text(&|r| &r.0.id),
            text(&|r| &r.0.event),
            text(&|r| &r.0.hook_id),
            text(&|r| &r.0.hook_installation),
            Arc::new(TimestampMillisecondArray::from_iter_values(
                rows.iter().map(|r| r.0.received_at_ms),
            )),
            Arc::new(StringArray::from_iter_values(payloads.iter())),
            text(&|r| &r.1.repository),
            text(&|r| &r.1.organization),
            text(&|r| &r.1.sender),
            text(&|r| &r.1.action),
            text(&|r| &r.1.organization_id),
            text(&|r| &r.1.repository_id),
            text(&|r| &r.1.sender_id),
            text(&|_| ""),
        ];
        self.writer
            .write(&RecordBatch::try_new(self.schema.clone(), columns)?)?;
        self.writer.flush()?;
        self.rows += rows.len();
        Ok(())
    }

    /// Closes the file and returns the number of its rows.
    pub fn finish(self) -> Result<usize> {
        self.writer.into_inner()?.sync_all()?;
        Ok(self.rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{sample, Writer};

    #[test]
    fn a_segment_becomes_a_file_with_the_same_events() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path()).unwrap();
        let sent: Vec<Event> = (0..3000).map(sample).collect();
        for e in &sent {
            w.append(e.clone()).unwrap();
        }
        let segment = wal::rotated(&mut w);
        let path = pack_segment(dir.path(), &segment).unwrap().unwrap();
        assert!(!segment.exists());
        assert_eq!(
            wal::list_parquet(dir.path()).unwrap(),
            vec![(1, 3000, path.clone())]
        );

        let index = read_index(&path).unwrap();
        assert_eq!(index.len(), 3000);
        assert_eq!(index[0].event, "pull_request");
        assert_eq!(index[0].fields.number, 1);
        assert_eq!(index[1].fields.number, 0);
        assert_eq!(index[7].fields.repository_id, "11");

        let rows = read_rows(&path, 1, &[0, 1500, 2999], true).unwrap();
        assert_eq!(rows.len(), 3);
        for (e, f) in &rows {
            let want = &sent[(e.seq - 1) as usize];
            assert_eq!(
                (&e.id, &e.payload, e.received_at_ms),
                (&want.id, &want.payload, want.received_at_ms)
            );
            assert_eq!(f, &extract(&e.event, &e.payload).unwrap());
        }

        // without the payload column: the same rows and fields
        let light = read_rows(&path, 1, &[0, 1500, 2999], false).unwrap();
        assert_eq!(light.len(), 3);
        for ((e, f), (full, full_f)) in light.iter().zip(&rows) {
            assert!(e.payload.is_empty());
            assert_eq!((e.seq, &e.id, &e.event), (full.seq, &full.id, &full.event));
            assert_eq!(f, full_f);
        }
        let mut n = 0;
        scan(&path, None, &mut |row, _, _| {
            assert_eq!(row, n);
            n += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 3000);
    }
}
