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

## What the shadow does not do yet

- `/status` and `/site`.
- The user route has only the events that the user sent. The services
  also route by author, assignee and reviewer.
- The pull request route has no CI events.
