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

fn daily_key(daily: &str, day: NaiveDate) -> Key {
    Key::from(format!("{daily}/{day}.parquet"))
}

/// Yesterday, and the days of the week before it that have no daily
/// file: a timer that missed some days catches up.
async fn days_to_compact(store: &dyn ObjectStore, daily: &str) -> Result<Vec<NaiveDate>> {
    let mut days = Vec::new();
    // one look at the clock: a run over midnight would leave a day out
    let today = chrono::Utc::now().date_naive();
    for back in (2..=7).rev() {
        let day = today - chrono::Days::new(back);
        let key = daily_key(daily, day);
        match store.head(&key).await {
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => days.push(day),
            // not "it has a file": the day would leave the week unwritten
            Err(e) => return Err(e).with_context(|| format!("look for {key}")),
        }
    }
    days.push(today - chrono::Days::new(1));
    Ok(days)
}

/// Writes `{daily}/{day}.parquet` for each day from the packed files on
/// the disk: every event received on that UTC day, sorted by time and
/// then id, each id once. A second run writes the same file.
///
/// It only adds. It takes no file away, and it does not put a file in
/// the place of one that has an event which the new file does not have:
/// the bucket can have daily files of a time whose packed files the
/// retention took, or of another receiver before this one.
///
/// The events that are still in the log are a part of their day: a run
/// right after a start, with segments that are not packed yet, writes a
/// whole day too.
pub async fn compact(
    data: &Path,
    store: &dyn ObjectStore,
    daily: &str,
    days: Option<&[NaiveDate]>,
    dry_run: bool,
) -> Result<()> {
    let _lock = lock(data)?;
    // the disk can still have events that the wipe is to take out
    if wipe_pending(data) && !dry_run {
        bail!("a wipe began and did not end: run it again first");
    }
    // the days of the timer are chosen with the lock: a wipe before it
    // can have removed a daily file
    let chosen;
    let days = match days {
        Some(days) => days,
        None => {
            chosen = days_to_compact(store, daily).await?;
            &chosen
        }
    };
    compact_locked(data, store, daily, days, dry_run).await
}

/// The ids of the daily file that the bucket has for a day; `None` when
/// it has none.
async fn daily_ids(
    data: &Path,
    store: &dyn ObjectStore,
    key: &Key,
) -> Result<Option<HashSet<String>>> {
    let body = match store.get(key).await {
        Ok(got) => got.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("read {key}")),
    };
    let tmp = wal::state_dir(data).join(".daily-before.parquet");
    fs::write(&tmp, &body)?;
    let ids = pack::read_ids(&tmp);
    fs::remove_file(&tmp)?;
    Ok(Some(ids?.into_iter().map(|r| r.0).collect()))
}

async fn compact_locked(
    data: &Path,
    store: &dyn ObjectStore,
    daily: &str,
    days: &[NaiveDate],
    dry_run: bool,
) -> Result<()> {
    // The log before the files: a segment that is packed between the two
    // looks is then in the files, and its events are here twice, which
    // the ids take care of. The other order could miss it.
    let wanted = |ms: i64| {
        days.iter()
            .any(|d| ms >= day_start(*d) && ms < day_start(*d + chrono::Days::new(1)))
    };
    let segments = log_events(data, |e| wanted(e.received_at_ms))?;
    // the time of the first and the last row of each file
    let mut spans = Vec::new();
    let packed = wal::list_parquet(data)?;
    // A segment that has its file is not read: the file is the truth.
    // The packer can leave such a segment for a time, and a wipe changes
    // the file only.
    let in_log: Vec<Event> = segments
        .into_iter()
        .filter(|(first, _, _)| !packed.iter().any(|(a, b, _)| a <= first && first <= b))
        .flat_map(|(_, _, events)| events)
        .collect();
    for (_, _, path) in packed {
        let ids = pack::read_ids(&path)?;
        if let (Some(first), Some(last)) = (ids.first(), ids.last()) {
            spans.push((path, first.1, last.1));
        }
    }
    for day in days {
        let (from, to) = (day_start(*day), day_start(*day + chrono::Days::new(1)));
        let key = daily_key(daily, *day);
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
            // the Go services before. The rows of the last instant stay for the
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
        // the events of the log came after those of every file
        for e in &in_log {
            if e.received_at_ms < from || e.received_at_ms >= to {
                continue;
            }
            if !seen.insert(e.id.clone()) {
                duplicates += 1;
                continue;
            }
            let fields = extract(&e.event, &e.payload).unwrap_or_default();
            group.push((e.clone(), fields));
        }
        group.sort_by(|a, b| (a.0.received_at_ms, &a.0.id).cmp(&(b.0.received_at_ms, &b.0.id)));
        writer.group(&group)?;
        let rows = writer.finish()?;
        let state = if rows == 0 {
            "none"
        } else if daily_ids(data, store, &key)
            .await?
            .is_some_and(|before| !before.is_subset(&seen))
        {
            // the disk does not have all of that day any more, or never had
            "skipped"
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

/// Takes the selected events out of the daily file of a day, in the
/// bucket itself: the file is read, and written again without them. It
/// does not need the packed files of the day, which the disk can have
/// lost or have only in part. A file with no event left is removed.
async fn wipe_daily(
    data: &Path,
    store: &dyn ObjectStore,
    daily: &str,
    day: NaiveDate,
    selector: &Selector,
) -> Result<()> {
    let key = daily_key(daily, day);
    let body = match store.get(&key).await {
        Ok(got) => got.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("read {key}")),
    };
    let before = wal::state_dir(data).join(format!(".daily-{day}.before.parquet"));
    let after = wal::state_dir(data).join(format!(".daily-{day}.parquet"));
    fs::write(&before, &body)?;
    drop(body);
    let mut writer = pack::DailyWriter::create(&after)?;
    let mut group: Vec<(Event, Fields)> = Vec::new();
    let (mut bytes, mut taken) = (0usize, 0usize);
    let kept = (|| {
        pack::scan(&before, None, &mut |_, e, f| {
            if selector.matches(&e) {
                taken += 1;
                return Ok(());
            }
            bytes += e.payload.len();
            group.push((e, f));
            // the file is in order: its row groups stay about as they were
            if bytes >= 64 << 20 {
                writer.group(&group)?;
                group.clear();
                bytes = 0;
            }
            Ok(())
        })?;
        writer.group(&group)?;
        writer.finish()
    })();
    fs::remove_file(&before)?;
    let kept = kept?;
    if taken == 0 {
        fs::remove_file(&after)?;
        return Ok(());
    }
    if kept == 0 {
        store
            .delete(&key)
            .await
            .with_context(|| format!("remove {key}"))?;
    } else {
        store
            .put(&key, fs::read(&after)?.into())
            .await
            .with_context(|| format!("upload {key}"))?;
    }
    fs::remove_file(&after)?;
    println!("wipe: {taken} events out of {key}, {kept} left");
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
    let (mut got, mut have, mut bytes, mut newest) = (0, 0, 0, 0);
    // an older version left a second object for some files, under the
    // day that they were packed
    let mut seen = HashSet::new();
    for object in objects {
        let key = object.location.to_string();
        let Some(name) = key.rsplit('/').next() else {
            continue;
        };
        let Some((first, last)) = wal::parse_parquet_name(name) else {
            continue;
        };
        let Some(day) = day_in_archive(prefix, &key) else {
            continue;
        };
        if from.is_some_and(|f| day < f) {
            continue;
        }
        if !seen.insert(first) {
            continue;
        }
        if local.contains(&first) {
            have += 1;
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
        "restore: {got} files, {bytes} bytes, and {have} files were there{}",
        if dry_run { ", dry run" } else { "" }
    );
    Ok(())
}

/// What a wipe removes. Every selector that is given must match.
#[derive(Default, Debug)]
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
    /// Days whose daily file is searched in any case. A daily file can
    /// have an event that no packed file has: the disk was lost after
    /// the daily job and before the backup.
    pub daily_days: Vec<NaiveDate>,
}

/// The pull request of an event that is not filed under it by its type:
/// a comment in the conversation of a pull request, which GitHub sends
/// as a comment of an issue, and a review thread.
fn pr_beside(kind: &str, payload: &[u8]) -> Option<u64> {
    let holder = match kind {
        "issue_comment" => "issue",
        "pull_request_review_thread" => "pull_request",
        _ => return None,
    };
    let v: serde_json::Value = serde_json::from_slice(payload).ok()?;
    let holder = v.get(holder)?;
    if kind == "issue_comment" && !holder.get("pull_request").is_some_and(|p| p.is_object()) {
        return None;
    }
    holder.get("number")?.as_u64()
}

/// Whether the payload has the account in any place: an object with a
/// `login` and this `id`. More than the user routes of the readers: a
/// wipe for a person must not leave an event that names them.
fn names_account(payload: &[u8], id: u64) -> bool {
    fn within(v: &serde_json::Value, id: u64) -> bool {
        match v {
            serde_json::Value::Object(o) => {
                (o.get("login").is_some_and(|l| l.is_string())
                    && o.get("id").and_then(json_id) == Some(id))
                    || o.values().any(|v| within(v, id))
            }
            serde_json::Value::Array(a) => a.iter().any(|v| within(v, id)),
            _ => false,
        }
    }
    serde_json::from_slice(payload).is_ok_and(|v| within(&v, id))
}

/// Whether a CI event names the pull request, in the whole of its list.
/// The index keeps 16 of them for the routes; a wipe must not stop there.
fn ci_names_pr(kind: &str, payload: &[u8], repository_id: &str, number: u64) -> bool {
    if !matches!(
        kind,
        "check_run" | "check_suite" | "workflow_run" | "workflow_job"
    ) {
        return false;
    }
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return false;
    };
    let named = v
        .get(kind)
        .and_then(|ci| ci.get("pull_requests"))
        .and_then(|list| list.as_array());
    named.into_iter().flatten().any(|pr| {
        // one whose base is another repository is not of this one
        let base = pr
            .get("base")
            .and_then(|b| b.get("repo"))
            .and_then(|r| r.get("id"))
            .and_then(json_id);
        pr.get("number").and_then(json_id) == Some(number)
            && base.is_none_or(|id| id.to_string() == repository_id)
    })
}

/// A GitHub id, which is a number or a string of digits.
fn json_id(v: &serde_json::Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}

/// An event on the relations of issues (`issue_dependencies`,
/// `sub_issues` and their kind) that has the issue as one of its sides.
/// A side can be of another repository than the event: `repo` is asked
/// of the side, from `{side}_repo` when the payload has it.
fn issue_beside(kind: &str, payload: &[u8], f: &Fields, repo: Option<&str>, number: u64) -> bool {
    if kind == "issue_comment" || !(kind.starts_with("issue_") || kind == "sub_issues") {
        return false;
    }
    let Ok(serde_json::Value::Object(top)) = serde_json::from_slice(payload) else {
        return false;
    };
    let here = format!("/repos/{}", f.repository);
    top.iter().any(|(name, side)| {
        if side.get("number").and_then(json_id) != Some(number) {
            return false;
        }
        let Some(repo) = repo else {
            return true;
        };
        let named = top
            .get(&format!("{name}_repo"))
            .and_then(|r| r.get("id"))
            .and_then(json_id)
            .map(|id| id.to_string());
        let of_side = match (named, side.get("repository_url").and_then(|u| u.as_str())) {
            (Some(id), _) => id,
            (None, Some(url)) if !url.ends_with(&here) => return false,
            _ => f.repository_id.clone(),
        };
        of_side == repo
    })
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
        // the repository of the issue, which need not be that of the event
        let relation = self
            .issue
            .is_some_and(|n| issue_beside(kind, &e.payload, &f, self.repo.as_deref(), n));
        (self.ids.is_empty() || self.ids.contains(&e.id))
            && (self.events.is_empty() || self.events.iter().any(|t| t == kind))
            && (relation || self.repo.as_ref().is_none_or(|r| *r == f.repository_id))
            && self.org.as_ref().is_none_or(|o| *o == f.organization_id)
            && self
                .user
                .is_none_or(|u| f.users.contains(&u) || names_account(&e.payload, u))
            && self.pr.is_none_or(|n| {
                (is_pr_type(kind) && f.number == n)
                    || u32::try_from(n).is_ok_and(|n| f.prs.contains(&n))
                    || ci_names_pr(kind, &e.payload, &f.repository_id, n)
                    || pr_beside(kind, &e.payload) == Some(n)
            })
            && self
                .issue
                .is_none_or(|n| (is_issue_type(kind) && f.number == n) || relation)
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

/// The day in the key of a packed object, `{prefix}/YYYY/MM/DD/{file}`.
/// `None` for another key below the prefix: it is not of this archive,
/// for example a file of an archive with a longer prefix.
fn day_in_archive(prefix: &str, key: &str) -> Option<NaiveDate> {
    // as the keys are written: the library escapes some characters
    let rest = key
        .strip_prefix(Key::from(prefix).as_ref())?
        .strip_prefix('/')?;
    let (day, name) = (rest.get(..10)?, rest.get(10..)?.strip_prefix('/')?);
    let shape = day.bytes().enumerate().all(|(i, b)| match i {
        4 | 7 => b == b'/',
        _ => b.is_ascii_digit(),
    });
    if !shape || name.is_empty() || name.contains('/') {
        return None;
    }
    NaiveDate::parse_from_str(day, "%Y/%m/%d").ok()
}

/// Whether a wipe began and did not end. The backup waits then: the
/// second run of the wipe needs the files, and a file that the wipe did
/// not change yet would go over its object in the bucket.
pub fn wipe_pending(data: &Path) -> bool {
    owed_days_path(data).exists()
}

fn read_days(path: &Path) -> Result<BTreeSet<NaiveDate>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        // not "no day": the days would be forgotten
        Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
    };
    text.lines()
        .filter(|l| !l.starts_with("wipe "))
        .map(|l| {
            NaiveDate::parse_from_str(l, "%Y-%m-%d")
                .with_context(|| format!("a day in {}", path.display()))
        })
        .collect()
}

/// What the wipe that began is: its selector and where it works. The
/// first line of its file. `None` for no wipe, and an empty text for the
/// file of a version that did not write it.
fn read_owed_wipe(data: &Path) -> Result<Option<String>> {
    match fs::read_to_string(owed_days_path(data)) {
        Ok(text) => Ok(Some(
            text.lines()
                .next()
                .and_then(|l| l.strip_prefix("wipe "))
                .unwrap_or_default()
                .to_string(),
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).context("read the wipe that began"),
    }
}

fn read_owed_days(data: &Path) -> Result<BTreeSet<NaiveDate>> {
    read_days(&owed_days_path(data))
}

/// Whole or not at all: a file that is cut in the middle would lose the
/// days of the files that are wiped already.
fn write_owed_days(data: &Path, wipe: &str, days: &BTreeSet<NaiveDate>) -> Result<()> {
    let mut text = format!("wipe {wipe}\n");
    text.extend(days.iter().map(|d| format!("{d}\n")));
    write_text(data, &owed_days_path(data), &text)
}

fn write_text(data: &Path, path: &Path, text: &str) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    fs::File::open(wal::state_dir(data))?.sync_all()?;
    Ok(())
}

/// The events of each log segment that `keep` takes, with the first
/// sequence of the segment.
///
/// A segment with a wrong record is an error: an event after that place
/// would be missed. The packer puts a closed one away in its next
/// round. A record that the receiver is writing is not that: it is a
/// short read, which ends the segment.
fn log_events(
    data: &Path,
    keep: impl Fn(&Event) -> bool,
) -> Result<Vec<(u64, PathBuf, Vec<Event>)>> {
    let mut found = Vec::new();
    for (first, path) in wal::list_segments(data)? {
        match wal::read_segment(&path) {
            Ok(segment) => {
                if let Some(why) = &segment.damage {
                    bail!("{} cannot be read to its end ({why}): run again when the packer has taken it", path.display());
                }
                let events = segment.events.into_iter().filter(|e| keep(e)).collect();
                found.push((first, path, events));
            }
            // packed and removed since the listing
            Err(e)
                if e.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
                }) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(found)
}

/// The matches of the selector in each log segment.
fn waiting_in_segments(data: &Path, selector: &Selector) -> Result<Vec<(PathBuf, usize)>> {
    Ok(log_events(data, |e| selector.matches(e))?
        .into_iter()
        .map(|(_, path, events)| (path, events.len()))
        .collect())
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
///
/// `place` names the bucket for the file of a pending wipe: its name and
/// its endpoint.
pub async fn wipe(
    data: &Path,
    place: &str,
    bucket: Option<(&dyn ObjectStore, &str, Option<&str>)>,
    selector: &Selector,
    dry_run: bool,
) -> Result<()> {
    if selector.is_empty() {
        bail!("a wipe needs a selector: --id, --event, --repo, --org, --user, --pr, --issue or --from");
    }
    if !selector.daily_days.is_empty() && !matches!(bucket, Some((_, _, Some(_)))) {
        bail!("--daily-day needs the bucket of the daily files: S3_BUCKET and the settings of the units");
    }
    let _lock = lock(data)?;
    // A wipe that began and did not end is run again as it was: the
    // days whose daily files it still owes are in its file, and another
    // wipe would take them out without the events of that one.
    let this = format!(
        "{selector:?} in {place:?} {:?}",
        bucket.map(|(_, prefix, daily)| (prefix, daily))
    )
    .replace('\n', " ");
    if let Some(began) = read_owed_wipe(data)? {
        if began.is_empty() && !dry_run {
            bail!("a wipe of an older version began and did not end, and its file does not say which one: run it again with that version first");
        }
        if began != this && !dry_run {
            bail!("a wipe began and did not end: run it again first, with the same selector and the same bucket settings. It was: {began}");
        }
    }
    let dir = wal::parquet_dir(data);
    let (mut wiped, mut files) = (0, 0);
    let mut days = read_owed_days(data)?;
    let mut listed = HashSet::new();
    // every object of the bucket by its file name: an older version
    // named the object of a file by the day it was packed, and such a
    // copy under another day must go too
    let mut objects: Option<HashMap<String, Vec<Key>>> = None;
    for (first, _, path) in wal::list_parquet(data)? {
        listed.insert(first);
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
        // Before the wipe is pending: a bucket that refuses the wipe has
        // changed nothing, and leaves nothing to finish.
        if let (Some((store, prefix, _)), None) = (bucket, &objects) {
            let listed: Vec<_> = store
                .list(Some(&Key::from(prefix)))
                .try_collect()
                .await
                .context("list the bucket")?;
            let mut by_name: HashMap<String, Vec<Key>> = HashMap::new();
            for object in listed {
                if day_in_archive(prefix, object.location.as_ref()).is_none() {
                    continue;
                }
                let name = object.location.filename().unwrap_or_default().to_string();
                by_name.entry(name).or_default().push(object.location);
            }
            objects = Some(by_name);
        }
        days.extend(hits.iter().map(|i| day_of(rows[*i].0.received_at_ms)));
        write_owed_days(data, &this, &days)?;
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
    if !dry_run && !selector.daily_days.is_empty() {
        days.extend(&selector.daily_days);
        write_owed_days(data, &this, &days)?;
    }
    println!(
        "wipe: {wiped} events in {files} files{}",
        if dry_run { ", dry run" } else { "" }
    );
    if dry_run {
        return Ok(());
    }
    if let Some((store, _, Some(daily))) = bucket {
        for day in &days {
            wipe_daily(data, store, daily, *day, selector).await?;
        }
    }
    // A delivery can come while the wipe runs. It is in the log, or in a
    // file that was packed after the files were listed. The log before
    // the files: a segment that is packed between the two looks is then
    // in the files.
    let in_log: usize = waiting_in_segments(data, selector)?
        .iter()
        .map(|(_, matches)| matches)
        .sum();
    let mut in_new_files = 0;
    for (first, _, path) in wal::list_parquet(data)? {
        if !listed.contains(&first) {
            let rows = pack::read_file(&path, first)?;
            in_new_files += rows.iter().filter(|r| selector.matches(&r.0)).count();
        }
    }
    if in_log + in_new_files > 0 {
        // pending until the second run: the daily job and the backup
        // would make these events public meanwhile
        write_owed_days(data, &this, &days)?;
        bail!("more events came during the wipe, {in_log} in the log and {in_new_files} in a new packed file: run the wipe again in some minutes. The backup and the daily job wait for it");
    }
    // The files that this run or one before it gave their names: a
    // power loss must not bring an old file back after the wipe ended.
    fs::File::open(&dir)?.sync_all()?;
    match fs::remove_file(owed_days_path(data)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    // a power loss must not bring the file back
    fs::File::open(wal::state_dir(data))?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wipe_of_a_pull_request_takes_its_conversation_and_its_threads() {
        let event = |kind: &str, payload: &str| Event {
            event: kind.to_string(),
            payload: payload.as_bytes().to_vec(),
            ..sample(1)
        };
        let pr = Selector {
            pr: Some(7),
            ..Default::default()
        };
        let comment = r#"{"issue":{"number":7,"pull_request":{"url":"u"}},"comment":{"body":"x"}}"#;
        assert!(pr.matches(&event("issue_comment", comment)));
        let thread = r#"{"pull_request":{"number":7},"thread":{}}"#;
        assert!(pr.matches(&event("pull_request_review_thread", thread)));
        let author = Selector {
            user: Some(99),
            ..Default::default()
        };
        let named = r#"{"pull_request":{"number":7,"user":{"login":"a","id":99}},"thread":{}}"#;
        assert!(author.matches(&event("pull_request_review_thread", named)));
        // an id that is not of an account
        let not = r#"{"pull_request":{"number":7,"id":99},"thread":{"id":99}}"#;
        assert!(!author.matches(&event("pull_request_review_thread", not)));
        let issue7 = Selector {
            issue: Some(7),
            ..Default::default()
        };
        let blocked = r#"{"action":"blocked_by_added","blocked_issue":{"number":7,"repository_url":"https://api.github.com/repos/o/r"},"blocking_issue":{"number":9},"repository":{"id":1,"full_name":"o/r"}}"#;
        assert!(issue7.matches(&event("issue_dependencies", blocked)));
        let elsewhere = r#"{"blocked_issue":{"number":8},"blocking_issue":{"number":7,"repository_url":"https://api.github.com/repos/o/other"},"repository":{"id":1,"full_name":"o/r"}}"#;
        // with no repository, the number is enough, as for an issue event
        assert!(issue7.matches(&event("issue_dependencies", elsewhere)));
        let here7 = Selector {
            issue: Some(7),
            repo: Some("1".into()),
            ..Default::default()
        };
        assert!(!here7.matches(&event("issue_dependencies", elsewhere)));
        assert!(here7.matches(&event("issue_dependencies", blocked)));
        // the issue of repository 5 in an event of repository 1
        let a7 = Selector {
            issue: Some(7),
            repo: Some("5".into()),
            ..Default::default()
        };
        let child = r#"{"action":"parent_issue_added","parent_issue":{"number":7},"parent_issue_repo":{"id":5},"sub_issue":{"number":12},"repository":{"id":1,"full_name":"o/b"}}"#;
        assert!(a7.matches(&event("sub_issues", child)));
        let b7 = Selector {
            issue: Some(7),
            repo: Some("1".into()),
            ..Default::default()
        };
        assert!(!b7.matches(&event("sub_issues", child)));
        // the 17th pull request of a CI event, past what the index keeps
        let many: Vec<String> = (1..=17).map(|n| format!(r#"{{"number":{n}}}"#)).collect();
        let run = format!(
            r#"{{"check_run":{{"pull_requests":[{}]}},"repository":{{"id":1}}}}"#,
            many.join(",")
        );
        let last = Selector {
            pr: Some(17),
            ..Default::default()
        };
        assert!(last.matches(&event("check_run", &run)));
        // an id as a string
        let owner = r#"{"repository":{"id":1,"owner":{"login":"a","id":"99"}}}"#;
        assert!(author.matches(&event("push", owner)));
        // a comment of an issue with that number is not of the pull request
        let issue = r#"{"issue":{"number":7},"comment":{"body":"x"}}"#;
        assert!(!pr.matches(&event("issue_comment", issue)));
        let other = r#"{"issue":{"number":8,"pull_request":{}},"comment":{}}"#;
        assert!(!pr.matches(&event("issue_comment", other)));
    }

    #[test]
    fn only_a_key_with_the_day_layout_is_of_the_archive() {
        let day = NaiveDate::from_ymd_opt(2026, 12, 1);
        assert_eq!(day_in_archive("events", "events/2026/12/01/a.parquet"), day);
        assert_eq!(day_in_archive("a/b", "a/b/2026/12/01/a.parquet"), day);
        let escaped = Key::from("ev#1/2026/12/01/a.parquet");
        assert_eq!(day_in_archive("ev#1", escaped.as_ref()), day);
        for other in [
            "events/staging/2026/12/01/a.parquet",
            "events/manual/export/backup/a.parquet",
            "events/2026/12/1/a.parquet",
            "events/+026/12/01/a.parquet",
            "events/2026/13/01/a.parquet",
            "events/2026/12/01/",
            "events/2026/12/01/x/a.parquet",
            "events-2/2026/12/01/a.parquet",
        ] {
            assert_eq!(day_in_archive("events", other), None, "{other}");
        }
    }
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
        compact(dir.path(), &store, "daily", Some(&[day]), false)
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
            Some(&[day - chrono::Days::new(5)]),
            false,
        )
        .await
        .unwrap();
        assert_eq!(keys(&store).await.len(), 1);
    }

    async fn ids_of(store: &InMemory, dir: &Path, day: NaiveDate) -> Vec<String> {
        let got = store.get(&daily_key("daily", day)).await.unwrap();
        let copy = dir.join("daily-copy.parquet");
        fs::write(&copy, got.bytes().await.unwrap()).unwrap();
        let ids = pack::read_ids(&copy).unwrap();
        ids.into_iter().map(|r| r.0).collect()
    }

    #[tokio::test]
    async fn the_daily_job_only_adds_to_what_the_bucket_has() {
        let dir = tempfile::tempdir().unwrap();
        let day = NaiveDate::from_ymd_opt(2026, 12, 6).unwrap();
        let (t, a_day) = (day_start(day), 86_400_000);
        let days = [
            NaiveDate::from_ymd_opt(2026, 11, 1).unwrap(),
            day,
            day + chrono::Days::new(1),
            day + chrono::Days::new(2),
        ];
        let mut w = Writer::open(dir.path()).unwrap();
        for (n, ms, id) in [
            (0, t + 10, "d6-a"),
            (1, t + 20, "d6-b"),
            (2, t + a_day + 5, "d7-a"),
            (3, t + a_day + 6, "d7-b"),
            (4, t + 2 * a_day + 5, "d8-a"),
        ] {
            w.append(at(n, ms, id)).unwrap();
            let seg = rotated(&mut w);
            pack::pack_segment(dir.path(), &seg).unwrap();
        }
        let store = InMemory::new();
        compact(dir.path(), &store, "daily", Some(&days), false)
            .await
            .unwrap();
        // a day with no event has no file
        assert_eq!(keys(&store).await.len(), 3);

        // The retention takes the first three files: the disk has no
        // event of day 6 and a part of day 7. Day 8 gets one more event.
        for (first, _, path) in wal::list_parquet(dir.path()).unwrap() {
            if first <= 3 {
                fs::remove_file(path).unwrap();
            }
        }
        w.append(at(5, t + 2 * a_day + 9, "d8-b")).unwrap();
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        compact(dir.path(), &store, "daily", Some(&days), false)
            .await
            .unwrap();
        // no file is taken away, and none loses an event
        assert_eq!(keys(&store).await.len(), 3);
        assert_eq!(ids_of(&store, dir.path(), days[1]).await, ["d6-a", "d6-b"]);
        assert_eq!(ids_of(&store, dir.path(), days[2]).await, ["d7-a", "d7-b"]);
        // the day that the disk has whole gets its new event
        assert_eq!(ids_of(&store, dir.path(), days[3]).await, ["d8-a", "d8-b"]);

        // The end of a day is still in the log, as after a start with
        // segments to pack: it is a part of the day.
        w.append(at(6, t + 3 * a_day - 1, "d8-last")).unwrap();
        compact(dir.path(), &store, "daily", Some(&days[3..]), false)
            .await
            .unwrap();
        assert_eq!(
            ids_of(&store, dir.path(), days[3]).await,
            ["d8-a", "d8-b", "d8-last"]
        );
        // packed since, the same file again
        let seg = rotated(&mut w);
        pack::pack_segment(dir.path(), &seg).unwrap();
        compact(dir.path(), &store, "daily", Some(&days[3..]), false)
            .await
            .unwrap();
        assert_eq!(
            ids_of(&store, dir.path(), days[3]).await,
            ["d8-a", "d8-b", "d8-last"]
        );
    }

    #[tokio::test]
    async fn a_wipe_searches_a_named_day_that_no_packed_file_leads_to() {
        let dir = tempfile::tempdir().unwrap();
        let day = NaiveDate::from_ymd_opt(2026, 12, 6).unwrap();
        let t = day_start(day);
        let mut w = Writer::open(dir.path()).unwrap();
        for (n, ms, id) in [(0, t + 10, "kept"), (1, t + 20, "secret")] {
            w.append(at(n, ms, id)).unwrap();
            let seg = rotated(&mut w);
            pack::pack_segment(dir.path(), &seg).unwrap();
        }
        let store = InMemory::new();
        compact(dir.path(), &store, "daily", Some(&[day]), false)
            .await
            .unwrap();
        // the disk is lost before the backup sent the file of the event
        let (_, _, lost) = wal::list_parquet(dir.path()).unwrap().remove(1);
        fs::remove_file(lost).unwrap();
        let there = Some((&store as &dyn ObjectStore, "events", Some("daily")));
        let mut selector = Selector {
            ids: vec!["secret".into()],
            ..Default::default()
        };
        wipe(dir.path(), "", there, &selector, false).await.unwrap();
        assert_eq!(ids_of(&store, dir.path(), day).await, ["kept", "secret"]);
        selector.daily_days = vec![day];
        wipe(dir.path(), "", there, &selector, false).await.unwrap();
        assert_eq!(ids_of(&store, dir.path(), day).await, ["kept"]);
        assert!(!wipe_pending(dir.path()));
    }

    #[tokio::test]
    async fn a_wipe_takes_its_events_out_of_a_daily_file_that_the_disk_cannot_write_again() {
        let dir = tempfile::tempdir().unwrap();
        let day = NaiveDate::from_ymd_opt(2026, 12, 6).unwrap();
        let t = day_start(day);
        let mut w = Writer::open(dir.path()).unwrap();
        for (n, ms, id) in [
            (0, t + 10, "early"),
            (1, t + 20, "secret"),
            (2, t + 30, "late"),
        ] {
            w.append(at(n, ms, id)).unwrap();
            let seg = rotated(&mut w);
            pack::pack_segment(dir.path(), &seg).unwrap();
        }
        let store = InMemory::new();
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        compact(dir.path(), &store, "daily", Some(&[day]), false)
            .await
            .unwrap();
        // the retention takes the first file: the disk has a part of the day
        let (_, _, first) = wal::list_parquet(dir.path()).unwrap().remove(0);
        fs::remove_file(first).unwrap();

        let selector = Selector {
            ids: vec!["secret".into()],
            ..Default::default()
        };
        wipe(
            dir.path(),
            "",
            Some((&store, "events", Some("daily"))),
            &selector,
            false,
        )
        .await
        .unwrap();
        // the daily file lost the one event, and kept the event that the
        // disk no longer has
        assert_eq!(ids_of(&store, dir.path(), day).await, ["early", "late"]);
        // a second run finds nothing and changes nothing
        wipe(
            dir.path(),
            "",
            Some((&store, "events", Some("daily"))),
            &selector,
            false,
        )
        .await
        .unwrap();
        assert_eq!(ids_of(&store, dir.path(), day).await, ["early", "late"]);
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
            "",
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

        // the day has its daily file, with all six events
        let day = day_of(sample(0).received_at_ms);
        compact(dir.path(), &store, "daily", Some(&[day]), false)
            .await
            .unwrap();

        wipe(
            dir.path(),
            "",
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
        let daily = store
            .get(&daily_key("daily", day))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let copy = dir.path().join("daily-after.parquet");
        fs::write(&copy, &daily).unwrap();
        let ids: Vec<String> = pack::read_ids(&copy)
            .unwrap()
            .into_iter()
            .map(|r| r.0)
            .collect();
        assert_eq!(ids.len(), 5, "{ids:?}");
        assert!(!ids.contains(&"delivery-0".to_string()));

        let none = Selector::default();
        assert!(wipe(dir.path(), "", None, &none, false).await.is_err());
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
            "",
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
        // The wipe that began is pending. The backup takes no file from
        // the disk meanwhile, and no other wipe runs in its place: it
        // would end the pending one without its events.
        assert!(wipe_pending(dir.path()));
        let other = Selector {
            pr: Some(2),
            ..Default::default()
        };
        let there = Some((&store as &dyn ObjectStore, "events", Some("daily")));
        let refused = wipe(dir.path(), "", there, &other, false).await;
        let said = refused.unwrap_err().to_string();
        assert!(said.contains("a wipe began and did not end"), "{said}");
        // nor the same one for the disk only, for another prefix or for
        // another bucket
        assert!(wipe(dir.path(), "other bucket", there, &selector, false)
            .await
            .is_err());
        // and the backup waits
        let mut more = Writer::open(dir.path()).unwrap();
        more.append(sample(50)).unwrap();
        let seg = rotated(&mut more);
        pack::pack_segment(dir.path(), &seg).unwrap();
        let sent = keys(&store).await.len();
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        assert_eq!(keys(&store).await.len(), sent);
        assert!(wipe(dir.path(), "", None, &selector, false).await.is_err());
        let elsewhere = Some((&store as &dyn ObjectStore, "other", Some("daily")));
        assert!(wipe(dir.path(), "", elsewhere, &selector, false)
            .await
            .is_err());
        // a dry run only looks
        wipe(dir.path(), "", there, &other, true).await.unwrap();
        assert!(wipe_pending(dir.path()));

        wipe(
            dir.path(),
            "",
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
        assert!(!wipe_pending(dir.path()));
        // with nothing pending, another wipe runs, and the backup too
        wipe(dir.path(), "", there, &other, false).await.unwrap();
        archive::pass(&archive_cfg(dir.path()), &store)
            .await
            .unwrap();
        assert_eq!(keys(&store).await.len(), sent + 1);
        // the file of a version that did not name its wipe
        fs::write(owed_days_path(dir.path()), "2026-12-01\n").unwrap();
        let said = wipe(dir.path(), "", there, &other, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(said.contains("older version"), "{said}");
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
        compact(dir.path(), &store, "daily", Some(&[day]), false)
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
            "",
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
