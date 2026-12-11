# Metrics

Each unit serves Prometheus metrics on its `METRICS_LISTEN_ADDR`, at
`/metrics`, with `/healthz` beside it. The address is apart from the
public routes. The receiver also has `/metrics` on the address of
`/webhook`; do not send that path to it from the internet. The nginx of
the module sends only `/webhook`. The [NixOS module](nixos-module.md) lists the addresses
in `services.octoflow.metricsTargets`.

Every process also has `process_resident_memory_bytes` and
`process_cpu_seconds_total`.

## Receiver

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_webhook_requests_total` | `status`, `event_type`, `organization` | requests to `/webhook`, by outcome |
| `octoflow_webhook_request_duration_seconds` | `event_type` | histogram: from the request to the answer |
| `octoflow_webhook_payload_size_bytes` | `event_type` | histogram: size of the bodies of the deliveries that were stored |
| `octoflow_wal_next_sequence` | | the sequence that the next event gets |
| `octoflow_pack_files_total` | | packed files written |
| `octoflow_pack_failures_total` | | segments that could not be packed; the segment stays |

`status` is one of:

| Status | HTTP | Meaning |
|---|---|---|
| `success` | 200 | stored |
| `duplicate` | 200 | a delivery id that is stored already |
| `success_ping` | 200 | the `ping` that GitHub sends for a new hook; not stored |
| `invalid_signature` | 401 | no signature, or a wrong one |
| `missing_headers`, `bad_content_type` | 400 | not a delivery of GitHub |
| `org_not_allowed` | 403 | not in `WEBHOOK_ALLOWED_ORGS` |
| `too_large` | 413 | a body that says that it is above 25 MB |
| `invalid_payload`, `read_error` | 400 | a body that is not JSON; a body that was cut off, or that is above 25 MB and did not say so |
| `store_error` | 503 | the delivery could not be written; a full disk |

`too_large`, `invalid_payload`, `read_error` and `store_error` lose an
event. `/status` counts those four as refused.

## Reader

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_sse_clients` | | open streams |
| `octoflow_sse_events_sent_total` | `route` | events sent, replay and live: `all`, `org`, `repo`, `user`, `pr`, `issue`, `type` |
| `octoflow_sse_replay_failures_total` | | replays that ended because a stored event could not be read |
| `octoflow_feed_requests_total` | `route`, `result` | requests for an [Atom feed](feeds.md): `built`, `unchanged` or `not_modified` (both a 304), `busy` (a 503) or `error` |
| `octoflow_stream_messages` | | events in the index |
| `octoflow_stream_first_event_timestamp_seconds`, `octoflow_stream_last_event_timestamp_seconds` | | time of the oldest and of the newest event |
| `octoflow_store_files`, `octoflow_store_segments` | | packed files and log segments that the reader has open |

## Backup

| Series | Meaning |
|---|---|
| `octoflow_archive_files_uploaded_total`, `octoflow_archive_bytes_uploaded_total` | uploads |
| `octoflow_archive_failures_total` | failed passes; the series is not there before the first one |
| `octoflow_archive_files_waiting` | packed files that are not in the bucket yet |
| `octoflow_archive_cursor_sequence` | the last sequence that is in the bucket |
| `octoflow_archive_files_removed_total` | files that the retention took from the disk |

## What to alert on

| Condition | Meaning |
|---|---|
| `time() - octoflow_stream_last_event_timestamp_seconds` above some minutes | no event arrives, or the readers do not follow |
| an increase of `octoflow_webhook_requests_total{status="store_error"}` | deliveries are lost |
| `octoflow_archive_files_waiting` above 12 for 30 minutes | the backup is an hour behind |
| `octoflow_sse_clients` near 1,000 | a reader is full |

A delivery that never reaches the receiver is in no metric of Octoflow:
count the answers of nginx to `/webhook` that are not 200.
