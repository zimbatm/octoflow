# Run the Rust rewrite in shadow mode

`rs/` holds a rewrite of Octoflow without NATS. Shadow mode runs it
beside the services on the same deliveries, so that its results can be
compared before it serves anything.

## What runs

```nix
services.octoflow.shadow.enable = true;
```

| Unit | Command | Does |
|---|---|---|
| `octoflow-rs-ingest` | `octoflow-rs ingest` | receives a copy of each delivery, appends it to a log segment, packs closed segments into Parquet files |
| `octoflow-rs-serve` | `octoflow-rs serve` | the SSE routes, from the files |
| `octoflow-rs-archive` | `octoflow-rs archive` | uploads each Parquet file to `shadow.s3KeyPrefix`, removes files older than `shadow.retentionDays` from the disk |

The three share only `/var/lib/octoflow-rs`. nginx sends the copy with
`mirror` and drops the answer. It gives the shadow 1 second to connect
and 2 seconds to answer.

## Compare

The shadow units export the metrics of the services under the same
names, each on its own address in `metricsListen`:

| Unit | Address | Same names as | Its own |
|---|---|---|---|
| `octoflow-rs-ingest` | `rs-ingest`, `127.0.0.1:9190` | `octoflow_webhook_requests_total`, `octoflow_webhook_request_duration_seconds`, `octoflow_webhook_payload_size_bytes` | `octoflow_wal_next_sequence`, `octoflow_pack_files_total`, `octoflow_pack_failures_total` |
| `octoflow-rs-serve` | `rs-serve`, `127.0.0.1:9191` | `octoflow_sse_clients`, `octoflow_sse_events_sent_total`, `octoflow_stream_messages`, `octoflow_stream_first_event_timestamp_seconds`, `octoflow_stream_last_event_timestamp_seconds` | `octoflow_store_files`, `octoflow_store_segments`, `octoflow_sse_replay_failures_total` |
| `octoflow-rs-archive` | `rs-archive`, `127.0.0.1:9192` | | `octoflow_archive_files_uploaded_total`, `octoflow_archive_bytes_uploaded_total`, `octoflow_archive_failures_total`, `octoflow_archive_files_removed_total`, `octoflow_archive_cursor_sequence`, `octoflow_archive_files_waiting` |

They are in `metricsTargets`, so a scrape of every target gets them.
One query then shows both by the label of the scrape, for example the
deliveries stored per minute:

```promql
sum by (job) (rate(octoflow_webhook_requests_total{status="success"}[5m])) * 60
```

A rule that sums one of these names without that label counts each
delivery twice while the shadow runs: give it the job of the service.

The status `store_error` of the shadow is `publish_error` in the
services. The same route on both servers:

```console
$ curl -sN 'http://127.0.0.1:8181/events/repo/NixOS/nixpkgs?last=5&payload=none'
$ curl -sN 'http://127.0.0.1:8191/events/repo/NixOS/nixpkgs?last=5&payload=none'
```

The `id` of each event is the same on both. The SSE `id:` line is not:
each server has its own sequence.

`octoflow-rs compare --data-dir DIR FILE...` compares a data directory
with archive files of the same period by delivery id, for example the
files of the shadow with the daily file of the services. It prints the
deliveries that only one side has, and leaves out two minutes at each
end of the common period.

```console
$ octoflow-rs compare --data-dir /var/lib/octoflow-rs github-events-daily/2026-12-06.parquet
compare: from 2026-12-06T22:51:49.672000Z to 2026-12-06T23:57:59.133000Z
compare: 8330 in the archive files, 8330 in the data directory
compare: 0 only in the archive files
compare: 0 only in the data directory
compare: both sides have the same deliveries
```

`octoflow-rs verify --data-dir DIR FILE...` compares a data directory
with archive files, event by event. It expects the same order, so it
fits a directory that `octoflow-rs replay` filled from those files.

## What can be lost

| Stop | Lost |
|---|---|
| `systemctl stop`, a deploy | nothing; the socket holds the deliveries until the unit is back |
| the process is killed | nothing that got a 200 |
| the host loses power | the deliveries that the kernel had not written yet, some seconds: the receiver does not sync the log. A host that is down loses more than that, because GitHub does not send a delivery again |
| a record of a segment is damaged on disk | that record and the ones after it in the segment; the packer keeps the segment as `*.damaged` |

After a stop that was not clean, the next start leaves 1,000,000
sequences unused. A client may have seen events that the disk then
lost, and their sequences must not name other events.

## Models

`rs/spec/` has two [Quint](https://quint-lang.org) models of the parts
where an error loses or repeats events:

| Model | Covers | Invariants |
|---|---|---|
| `wal.qnt` | append, sync, rotate, pack, remove, and a start after a clean stop, a kill and a power loss | no delivery with a 200 is lost without a power loss; a power loss loses only what was not synced; a sequence never names two events, on disk or for a client |
| `handover.qnt` | one client that reads the history and then the live events, with a channel that drops messages | the client gets every event of its route up to its cursor, once, in order |

```console
$ cd rs/spec
$ quint run wal.qnt --invariant=safe --max-steps=50 --max-samples=200000
$ quint run handover.qnt --invariant=safe --max-steps=60 --max-samples=200000
```

`quint run` tries random runs; it is a search for an error, not a proof.

## What the shadow does better

- A replay does not hold the receiver: it reads an index in memory and
  the files, in another process.
- `?ref=` is in the index, so `last=N` with a ref gives the last N
  events of that branch. In the services it is a filter after delivery.
- `since=` and `Last-Event-ID` go back as far as the files on disk,
  `shadow.retentionDays`.
- A delivery that GitHub sends again under the same id is stored once.
  The receiver knows the ids of the last 600,000 to 1,200,000
  deliveries, also after a start.

## What the shadow does not do yet

- The user route has only the events that the user sent. The services
  also route by author, assignee and reviewer.
- The pull request route has no CI events.

- `refused` in `/status` has the deliveries that the shadow refused,
  not those of the receiver in front of GitHub.
