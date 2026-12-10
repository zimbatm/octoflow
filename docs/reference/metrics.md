# Metrics

Prometheus text format on `METRICS_LISTEN_ADDR` at `/metrics`, with a
liveness check at `/healthz`. One listener per process; in `octoflow
all` every series is on it. Labels are bounded: event types, statuses,
route kinds and sources, never ids, with one exception noted below.

## Webhook receiver

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_webhook_requests_total` | `event_type`, `organization`, `status` | one per request; `event_type` is set only after the signature was verified |
| `octoflow_webhook_request_duration_seconds` | `event_type` | histogram, request start to reply |
| `octoflow_webhook_payload_size_bytes` | `event_type` | histogram |

`status` values: `success`, `success_ping`, `invalid_signature`,
`missing_headers`, `bad_content_type`, `method_not_allowed`,
`too_large`, `read_error`, `org_not_allowed`, `invalid_payload`,
`publish_error`. `organization` is the login from the payload, one
series per organization that delivers.

## Publishing

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_nats_published_events_total` | `stream`, `event_type`, `status` | JetStream publishes from any service |
| `octoflow_nats_publish_duration_seconds` | `stream` | histogram, until the ack |

`status`: `success`, `publish_error`, `ack_error`, `timeout`,
`marshal_error`. `stream` is always `events`.

## Dispatcher

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_dispatched_events_total` | `status` | `ok`, `error` (nak, redelivered), `undecodable` (terminated) |
| `octoflow_dispatch_ci_events_total` | `event_type`, `link` | dispatched `check_run`, `check_suite`, `workflow_run`, `workflow_job` and `status` events. `link` says where the pull request came from: `payload` (the `pull_requests` list), `map` (the head commit in `octoflow_heads`), `none` (no pr copy) |

`none` is normal for CI on a branch without a pull request. A share of
`map` that falls to zero while pull requests are open means the bucket
`octoflow_heads` does not answer; the dispatcher logs a warning then.

## S3 service

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_s3_batches_written_total` | `status` | `success` or `upload_error` |
| `octoflow_s3_events_per_batch` | | histogram |
| `octoflow_s3_batch_size_bytes` | | histogram of payload bytes per batch |
| `octoflow_s3_write_duration_seconds` | | histogram, encode plus upload |

## SSE server

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_sse_clients` | | open connections |
| `octoflow_sse_events_sent_total` | `route` | `all`, `org`, `repo`, `user`, `pr`, `issue`, `type` |
| `octoflow_feed_requests_total` | `route`, `result` | only `octoflow-rs serve`: requests for an [Atom feed](feeds.md). `result` is `built`, `unchanged` or `not_modified` (both a 304), `busy` (a 503: too many feeds at a time) or `error` |

## public-ingest

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_public_ingest_polls_total` | `status` | `ok`, `not_modified`, `rate_limited`, `error` |
| `octoflow_public_ingest_events_total` | `source` | `events-api`, `gharchive` |

## Stream

Refreshed every 30 seconds by any process with a NATS connection and a
metrics listener.

| Series | Labels | Meaning |
|---|---|---|
| `octoflow_stream_messages` | | messages in the stream, primary and copies |
| `octoflow_stream_bytes` | | bytes stored |
| `octoflow_stream_consumers` | | consumers, SSE connections included |
| `octoflow_stream_first_event_timestamp_seconds` | | store time of the oldest message left, so the replay depth |
| `octoflow_stream_last_event_timestamp_seconds` | | store time of the newest message; its age says how long no event came in |
| `octoflow_consumer_pending` | `consumer` | messages not yet delivered to `event-dispatcher` or `s3-worker`; a growing value is a backlog |
| `octoflow_consumer_ack_pending` | `consumer` | delivered and not yet acked; `s3-worker` holds a batch here until it is uploaded |

SSE consumers are not in the `consumer` series: they come and go.

The Go runtime and process collectors of the Prometheus client are
exposed as well.

## NATS server

Not from octoflow: the NixOS module runs `prometheus-nats-exporter` on
`metricsListen.nats` (127.0.0.1:9185) against the server's monitoring
port. The series that matter, all labelled `server_id`:

| Series | Meaning |
|---|---|
| `gnatsd_varz_connections` | open client connections, one per octoflow unit |
| `gnatsd_varz_slow_consumers` | clients the server disconnected because they could not keep up |
| `gnatsd_varz_mem`, `gnatsd_varz_cpu` | resident memory and CPU percent of nats-server |
| `gnatsd_varz_in_msgs`, `gnatsd_varz_out_msgs` | messages in and out, counters |
| `jetstream_server_total_message_bytes` | bytes JetStream stores, against `jetstream_server_max_storage` |
| `jetstream_stream_total_messages` | per stream, labelled `stream_name` |
