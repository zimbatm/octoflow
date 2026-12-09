# NixOS module

`nixosModules.default` of the flake, defined in
`modules/nixos/default.nix`. Options live under `services.octoflow`.

## Options

| Option | Type | Default | Meaning |
|---|---|---|---|
| `enable` | bool | `false` | |
| `package` | package | the flake's package | |
| `webPackage` | package | the flake's `web` package | directory with the landing page, served by nginx at `/` |
| `natsUrl` | string | `nats://127.0.0.1:4222` | `NATS_URL` of every unit |
| `environment` | attrs of string | `{ }` | environment of every unit, for the settings they must share: `NATS_STREAM_MAX_AGE`, `NATS_STREAM_COPY_MAX_AGE`, `NATS_STREAM_MAX_BYTES`; see [configuration](configuration.md) |
| `nats.enable` | bool | `true` | run `services.nats` with JetStream on 127.0.0.1 and `max_payload` 32 MiB |
| `domain` | string or null | `null` | when set, nginx serves it with ACME: the dashboard at `/`, `= /webhook` to the receiver, everything else to the SSE server with buffering off and a 1 h read timeout. It also sets `services.nginx.enableReload` by default, so a config change does not restart nginx and refuse deliveries |
| `metricsListen` | attrs of string | `webhook = "127.0.0.1:9180"`, `dispatcher = ...9181`, `sse = ...9182`, `s3 = ...9183`, `public-ingest = ...9184`, `nats = ...9185` | `METRICS_LISTEN_ADDR` per service; `""` disables one. `nats` runs `prometheus-nats-exporter` against the local server, whose monitoring port is then 127.0.0.1:8222 |
| `metricsTargets` | attrs of string, read-only | | the entries of `metricsListen` that something listens on: no `s3` without a bucket, no `public-ingest` without repositories, no `nats` without the local server; build a scrape configuration from it |
| `webhook.listen` | string | `127.0.0.1:8180` | `WEBHOOK_LISTEN_ADDR` |
| `webhook.environmentFile` | path or null | `null` | systemd `EnvironmentFile` with `WEBHOOK_SECRET=`; without a secret the unit fails unless the file sets `WEBHOOK_ALLOW_UNSIGNED=true` |
| `webhook.accessLog` | string | `syslog:server=unix:/dev/log` | where nginx logs `/webhook`; the line is the combined format, then `rt=` the seconds the request took, `len=` the bytes received, `uct=` the seconds to connect to the receiver and `uht=` the seconds until its reply; `-` is a step that did not end |
| `shadow.enable` | bool | `false` | run the Rust rewrite beside the services: nginx sends it a copy of each delivery, and it serves nothing public; see [Shadow mode](../how-to/shadow-mode.md) |
| `shadow.ingestListen` | string | `127.0.0.1:8190` | where the shadow receiver listens |
| `shadow.serveListen` | string | `127.0.0.1:8191` | the SSE API of the shadow |
| `shadow.secondServeListen` | string or null | `127.0.0.1:8192` | the address of a second reader; `null` runs one reader |
| `shadow.alone` | bool | `false` | the Rust system runs by itself: no Go services, no NATS, no copy of the deliveries; its receiver answers GitHub and its readers serve the SSE API |
| `shadow.s3DailyPrefix` | string or null | `s3KeyPrefix` with `-daily` | first path element of the daily files of the shadow; with `alone` it can be the one of the services, so the one series of daily files goes on |
| `shadow.receiveFirst` | bool | `false` | the receiver of the shadow answers the deliveries of GitHub, and the receiver of the services gets the copy; without it, it is the other way |
| `shadow.serveReads` | bool | `false` | nginx sends the SSE API of `domain` to the readers of the shadow, and no longer to `sse.listen`; the event ids of the two differ |
| `shadow.firstSequence` | number | `1` | the sequence of the first event of a data directory that has none; above 1 it leaves room below for `octoflow-rs import`; no effect on a directory that has events |
| `shadow.memoryMax` | attrs of string | `ingest` 256M, `serve` 1G, `archive` 128M, `compact` 1G | the memory that each unit of the shadow may use, by its command, with no swap; past it the kernel stops that unit |
| `shadow.s3KeyPrefix` | string or null | `github-events-rs` | where the shadow uploads its Parquet files in `s3.bucket`; `null` uploads nothing |
| `shadow.retentionDays` | number | `30` | days that an uploaded file stays on the disk; `0` keeps all |
| `site.title` | string | `Octoflow` | `SITE_TITLE`, the name on the landing page |
| `site.intro` | string or null | `null` | `SITE_INTRO`, the introduction on the landing page |
| `site.streams` | attrs of string | `{ }` | `SITE_STREAMS`: label to SSE route, the streams the landing page offers first |
| `sse.listen` | string | `127.0.0.1:8181` | `SSE_LISTEN_ADDR` |
| `s3.bucket` | string or null | `null` | `S3_BUCKET`; the s3 unit exists only when set |
| `s3.endpoint` | string or null | `null` | `S3_ENDPOINT` |
| `s3.region` | string | `auto` | `AWS_REGION`; Hetzner Object Storage expects its location such as `fsn1`, R2 `auto` |
| `s3.keyPrefix` | string | `github-events` | `S3_KEY_PREFIX` |
| `s3.environmentFile` | path or null | `null` | `AWS_ACCESS_KEY_ID=` and `AWS_SECRET_ACCESS_KEY=` |
| `s3.daily.enable` | bool | `false` | run `octoflow compact` on a timer: one Parquet file per day, the file to [publish as a dataset](../how-to/publish-a-public-dataset.md); needs `s3.bucket`; makes nothing public |
| `s3.daily.prefix` | string or null | `null` | `S3_DAILY_PREFIX`; `null` is `keyPrefix` with `-daily` appended. Run `octoflow wipe` with the same value |
| `s3.daily.onCalendar` | string | `*-*-* 03:00:00 UTC` | when the timer runs, a systemd calendar expression |
| `publicIngest.repos` | list of string | `[]` | `PUBLIC_REPOS`; the public-ingest unit exists only when non-empty |
| `publicIngest.environmentFile` | path or null | `null` | `GITHUB_TOKEN=` |

## Units

| Unit | Runs | Exists when |
|---|---|---|
| `octoflow-webhook` | `octoflow webhook` | always |
| `octoflow-webhook.socket` | holds `webhook.listen` and hands it to the service, so a delivery that arrives during a restart waits and is not refused; the service has `stopIfChanged = false`, so a `nixos-rebuild switch` restarts it and leaves the socket open | always |
| `octoflow-dispatcher` | `octoflow dispatcher` | always |
| `octoflow-sse` | `octoflow sse` | always |
| `octoflow-s3` | `octoflow s3` | `s3.bucket` is set |
| `octoflow-compact` | `octoflow compact`, a oneshot: the daily file of yesterday | `s3.bucket` is set and `s3.daily.enable` |
| `octoflow-compact.timer` | starts `octoflow-compact` at `s3.daily.onCalendar`; `Persistent`, so a host that was down at that time runs it when it is back | same |
| `octoflow-public-ingest` | `octoflow public-ingest` | `publicIngest.repos` is non-empty |

Every unit: `DynamicUser`, `Restart=always` after 5 s, `ProtectSystem=strict`,
`ProtectHome`, `PrivateTmp`, `NoNewPrivileges`, kernel and cgroup
protection, `AF_INET`, `AF_INET6` and `AF_UNIX` only. All set
`NATS_STREAM_REPLICAS=1` and wait for `network-online.target` and, when
`nats.enable`, `nats.service`.

`octoflow-compact` has the same hardening and the environment of
`octoflow-s3`. It differs in three points: it does not restart, so a
failed run waits for the next timer; it does not wait for
`nats.service`; and it has no metrics address. Its result is one line in
the journal: `journalctl -u octoflow-compact`.

With `domain` set, nginx terminates TLS, proxies `/webhook` and the SSE
routes, accepts bodies up to 25 MB on `/webhook`, and limits each client address to
20 open streams and 10 requests per second on the SSE routes. `/webhook`
is not rate limited: GitHub does not retry a refused delivery.

The landing page is served at `/` from `webPackage`, which is apart from the binary so that a change to the page restarts no service; it reads
the SSE routes from its own origin. Any other static server can serve the
same file, opened with `?sse=https://<domain>`.

## Test

`checks/nixos.nix` boots a VM with the module, rustfs as the S3 store
and a webhook secret, then checks: a forged delivery gets 401 and a
signed one 200; the event arrives once on the org, repo and pr SSE
routes; every unit serves metrics and the dispatcher counted the event;
stopping the s3 unit uploads the batch; a restore brings a lost stream
back; the compaction unit runs, `octoflow compact` writes a daily file
that DuckDB reads and restore does not; a wipe removes the event from
the stream, the batch file and the daily file. `nix flake check` runs it.
