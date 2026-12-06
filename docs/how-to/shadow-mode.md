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

Deliveries that the shadow stored, by type:

```console
$ curl -s http://127.0.0.1:8190/metrics
octoflow_webhook_requests_total{event_type="check_run",status="success"} 1042
```

Compare with `octoflow_webhook_requests_total` of the receiver for the
same period. The same route on both servers:

```console
$ curl -sN 'http://127.0.0.1:8181/events/repo/NixOS/nixpkgs?last=5&payload=none'
$ curl -sN 'http://127.0.0.1:8191/events/repo/NixOS/nixpkgs?last=5&payload=none'
```

The `id` of each event is the same on both. The SSE `id:` line is not:
each server has its own sequence.

`octoflow-rs verify --data-dir DIR FILE...` compares a data directory
with archive files, event by event. It expects the same order, so it
fits a directory that `octoflow-rs replay` filled from those files.

## What can be lost

| Stop | Lost |
|---|---|
| `systemctl stop`, a deploy | nothing; the socket holds the deliveries until the unit is back |
| the process is killed | nothing that got a 200 |
| the host loses power | the deliveries of the last second: the log is synced once per second, not per delivery |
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

## What the shadow does not do yet

- The user route has only the events that the user sent. The services
  also route by author, assignee and reviewer.
- The pull request route has no CI events.
- A delivery that is sent twice is stored twice.
- `refused` in `/status` has the deliveries that the shadow refused,
  not those of the receiver in front of GitHub.
