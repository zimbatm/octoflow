# Troubleshoot

Each section starts from a symptom. Logs go to stderr (hivemind shows
them) or to the journal (`journalctl -u octoflow-rs-ingest` and so on,
on NixOS). Metrics are on `METRICS_LISTEN_ADDR` when it is set; the
NixOS module sets one port per unit.

## GitHub shows failed deliveries

Open the delivery in the "Recent Deliveries" of the hook and read the
response.

| Response | Cause | Fix |
|---|---|---|
| 401 Invalid signature | the secret in GitHub differs from `WEBHOOK_SECRET` | set the same value on both sides, then "Redeliver" |
| 400 | the webhook uses form encoding, or the body is not JSON | set the content type to `application/json` in GitHub |
| 403 | `WEBHOOK_ALLOWED_ORGS` does not list the organization | add it |
| 413 | a body above 25 MB | the limit of GitHub itself; nothing to do |
| 503 | the receiver could not write the delivery | the disk: `df`, and `journalctl -u octoflow-rs-ingest`; "Redeliver" when the cause is gone |
| 502 | nginx could not reach the receiver | `systemctl status octoflow-rs-ingest.socket` |
| connection refused or timeout | the host or nginx is down or not reachable | nginx, DNS, the firewall |

`octoflow_webhook_requests_total` counts every delivery by status.

## A delivery never reached the receiver

A delivery that the sender gave up on is in no counter of Octoflow,
because nginx did not pass it on. With the NixOS module, the nginx log
has it:

```console
$ journalctl -u nginx | grep 'POST /webhook' | grep -v '" 200 '
... "POST /webhook HTTP/1.1" 499 0 "-" "GitHub-Hookshot/..." rt=0.120 len=8840 uct=- uht=- ev=check_run id=5f0c...
```

`ev` and `id` are the event type and the delivery id of the headers,
so the line says which delivery was lost. `rt` is the time that the request took and `len` the bytes that nginx
received. `uct` is the time to connect to the receiver and `uht` the
time until its answer. A `-` is a step that did not begin.

| Status | Fields | Cause |
|---|---|---|
| 499, 400 | `uct=-`, `rt` small | the sender closed the request before it had sent the whole body |
| 408 | `uct=-`, `rt=60` | the sender stopped in the middle and stayed silent |
| 400 | `rt` near 10, `len` large | the upload of a large payload took longer than GitHub waits |
| 499 | `uct` is a number, `uht=-` | the receiver did not answer in time: see its journal |
| 502 | | the socket of the receiver is down |

The first two rows are on the side of the sender or of the network, and
nothing on the host repairs them. A person with admin rights on the
hook can send such a delivery again.

A delivery with `rt` near 5 seconds and a status of 200 is not lost:
one packet of it was lost on the way and sent again.

## The receiver does not start

| Log line | Cause |
|---|---|
| `WEBHOOK_SECRET is not set` | give it the secret; `WEBHOOK_ALLOW_UNSIGNED=true` is for tests only |
| an error about the data directory | `OCTOFLOW_DATA_DIR` is not set, or the unit may not write it |
| a segment kept as `*.damaged` | a log segment has a record that is wrong, bytes after its last whole record, or a wrong start. The events before that place are packed; the file stays in `wal/` for a look, and nothing reads it. After a stop that was not clean, one such file with the record that the stop cut is normal |

After a stop that was not clean, the receiver leaves 1,000,000 sequences
unused. That is as it must be; see
[the sequence](../explanation/architecture.md#the-sequence).

## A stream gets nothing

| Check | Meaning |
|---|---|
| `curl -s .../stats` | `last_sequence` rises when events arrive. If not, the fault is before the readers: the deliveries |
| `curl -N '.../events?last=3&payload=none'` | events here and none on your route: the route or its filters select nothing |
| a 404 on a name | the server has no event with that name yet. Use the numeric id |
| a 503 | the reader has 1,000 streams, or the address has 20 connections through nginx |
| `"reset": true` in `connected` | your `Last-Event-ID` is not of this server; the stream began at the live end |

`octoflow_stream_last_event_timestamp_seconds` of a reader is the time
of its newest event. A reader that is behind the receiver has an older
one than the other reader.

## The Status section of the page looks wrong

The landing page reads [`GET /status`](../reference/sse-api.md#status).
`curl -s .../status | jq 'del(.events, .refused)'` prints the totals
without the two series.

| Symptom | Cause |
|---|---|
| the last event is old | nothing reaches the receiver: the "Recent Deliveries" of the hook, then the nginx log |
| refused deliveries above zero | the receiver answered 503, 413 or 400 to a delivery: `octoflow_webhook_requests_total` by `status` |
| GitHub shows failed deliveries, the page shows none refused | the request did not reach the receiver, or its status is one that is not counted: 401 and 403 are refused on purpose |

## Nothing arrives in the bucket

| Check | Meaning |
|---|---|
| `systemctl status octoflow-rs-archive` | the unit exists only with a bucket in the configuration |
| `journalctl -u octoflow-rs-archive` | the error of the store: credentials, endpoint, region |
| `octoflow_archive_files_waiting` | packed files that are not in the bucket yet. It is 0 or 1 when the backup is well |
| `octoflow_archive_failures_total` | failed passes. The backup tries again, with a wait of up to 5 minutes |

No file leaves the disk before it is in the bucket, so a backup that
fails loses nothing while the disk has room.

## The daily file is missing

`journalctl -u octoflow-rs-compact` has one line for each day that the
job wrote. The timer writes yesterday and the days of the week before
it that have no file. For an older day, run
`octoflow-rs compact --day DATE` while the packed files of that day are
on the disk.

## A feed is empty or old

| Symptom | Cause |
|---|---|
| no entry | the feed has no CI events unless `type` asks for them; a feed with `action` looks at the newest 2,000 events of its route and types |
| a minute behind | the cache of nginx keeps a feed for a minute |
| a 400 | a parameter that a feed does not take; a feed takes `last`, `type`, `action` and `ref` |
| a 308 | the address was not in its one form; a feed reader follows it |
| a 503 | too many feeds at a time; the answer has `Retry-After` |

## A reader uses much memory

A reader takes about 50 bytes for each event in its index, so its
memory follows the retention. Past `memoryMax` the kernel stops the
reader, systemd starts it again, and the other reader answers
meanwhile. Lower `retentionDays`, or raise `memoryMax.serve`.

## A wipe ends with an error

Run it again. It says how many events are still in the open log
segment; those can be wiped after the segment is packed, five minutes
at most. See [Wipe events](wipe-events.md).
