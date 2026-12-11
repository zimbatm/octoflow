# Publish a public dataset

The receiver packs the events into a small Parquet file every five
minutes. `octoflow-rs compact` makes one file per day of them, at a key
that does not change. DuckDB, ClickHouse and pandas read that file
directly over HTTPS. This page is for the operator; the side of the
reader is in
[Query the Parquet files](query-the-parquet-archive.md#the-daily-files-over-https).

Octoflow never makes a bucket public. You do that step yourself, and
only for the prefix that you choose.

## What `compact` writes

One file per UTC day:

```
{S3_DAILY_PREFIX}/{YYYY-MM-DD}.parquet
github-events-daily/2026-11-21.parquet
```

| Property | Value |
|---|---|
| Rows | every event received on that day, by `received_at`, that the disk had when the file was written |
| Order | `received_at`, then `id` |
| Duplicates | one row per `id` |
| Columns | see [Event format](../reference/event-format.md#daily-file) |
| Row groups | about 64 MiB of payload each, about 5000 events |
| Source | the packed files on the disk of the host |

`S3_DAILY_PREFIX` is `{S3_KEY_PREFIX}-daily` by default.

The source is the disk, the packed files and the events that are still
in the log, so a day can be written while all its packed files are
there: for `retentionDays`, 30 by default. A file that is in
the bucket stays there after that. `compact` only adds: it removes no
file, and it does not put a file in the place of one that has an event
which the new file would not have. Such a day prints `daily=skipped`,
or `daily=none` when the disk has no event of the day at all.

## 1. Write the first files

The command reads the data directory and the settings of the backup;
see [Command line](../reference/cli.md#tools).

```bash
octoflow-rs compact --from 2026-11-20 --to 2026-11-21 --dry-run
octoflow-rs compact --from 2026-11-20 --to 2026-11-21
```

Give days that the disk has. Look at the dry run first: a day with
`events=0` or `daily=skipped` is a day that this host cannot write.

```
compact 2026-11-20: files=288 events=164795 duplicates=0 daily=written key=github-events-daily/2026-11-20.parquet
compact 2026-11-21: files=291 events=165230 duplicates=0 daily=written key=github-events-daily/2026-11-21.parquet
```

| Flag | Selects |
|---|---|
| none | yesterday, in UTC, and the days of the week before it that have no file |
| `--day DATE` | one day; today is allowed and gives a partial file |
| `--from DATE`, `--to DATE` | a range, inclusive; `--to` is yesterday by default |
| `--dry-run` | reads and counts, changes nothing in the bucket |

`files` counts the packed files read, and `events` the rows written.
`daily` is `written`, `none` (the day has no event; a file that is
there stays), `skipped` or `dry-run`. A day is skipped when the file in
the bucket has an event that the disk no longer has. A dry run changes nothing in the bucket;
it still writes its work file in the data directory.

A run for a day that has a file writes the file again, with the events
that came since, when the disk has every event of that file. If not,
it leaves the file: `daily=skipped`, or `daily=none` when the disk has
no event of the day. The rows and their order are the
same for the same events; the row groups can differ. Only a [wipe](wipe-events.md) takes a
daily file away, when it took the last event of the day.

A day of nixpkgs, 180,000 events, took some seconds and 340 MB of
memory.

## 2. Run it every day

On NixOS:

```nix
services.octoflow.s3.daily.enable = true;
```

This adds `octoflow-rs-compact.timer`, at 03:00 UTC, and
`octoflow-rs-compact.service`. See the
[NixOS module](../reference/nixos-module.md). On other systems, run
`octoflow-rs compact` from cron some minutes after midnight UTC or
later: the receiver packs the last events of a day up to five minutes
after midnight.

After a stop of some days, the next run also writes the days of the
last week that have no file. For more, run
`octoflow-rs compact --from DATE`.

## 3. Make the daily prefix readable

Readers need `GET` with `Range` on the daily files, and nothing else.
There are two ways.

**Public read on the daily prefix.** Stores with bucket policies (AWS S3
and most compatible stores) take a policy for one prefix:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": "*",
    "Action": "s3:GetObject",
    "Resource": "arn:aws:s3:::octoflow/github-events-daily/*"
  }]
}
```

Do not allow `s3:ListBucket` to everyone unless you want the other keys
to be visible too. Without it a reader cannot list the days, so publish
the first day of the dataset next to the URL.

**A CDN or a proxy in front.** Use this when the store has no policy
for a prefix (Cloudflare R2 makes a whole bucket public), or when you
want your own domain. Forward only the daily prefix. Check these points:

- `Range` requests pass. DuckDB and ClickHouse read the footer and then
  the columns they need.
- The cache time is short, or you purge the cache after a wipe and after
  a new compaction of an old day. A daily file can change.
- CORS allows `GET` and the `Range` header if browsers read the files.

Before you make a prefix public, know what the hook sends. A file has
the whole payload of each event. Some event types have payloads that are
not public, also for a public repository: security advisories and
alerts; see
[Configure the GitHub webhook](configure-github-webhook.md#3-add-the-webhook-in-github).
Publish only when the receiver gets none of those, or after a
[wipe](wipe-events.md) of what slipped through.

The prefix of the packed files holds the same events as the daily
prefix. Nobody needs it to read the dataset: keep it private.

## 4. Know what a wipe does

`octoflow-rs wipe` removes the selected events from the packed files,
from their objects in the bucket and from the daily files. See
[Wipe events](wipe-events.md). For a public dataset:

- Run the wipe with the `S3_KEY_PREFIX` and `S3_DAILY_PREFIX` of the
  units. With other values it does not find the daily files.
- A daily file with a selected event is written again without it. A day
  with no event left has no file.
- Copies that readers already downloaded stay with them. A CDN keeps
  its copy until you purge it. A bucket with versions keeps the old
  version until you delete it.
