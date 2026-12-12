# NixOS module

`nixosModules.default` of the flake, under `services.octoflow`. See
[Deploy on NixOS](../how-to/deploy-on-nixos.md) for a walk through it.

## Options

| Option | Type | Default | Meaning |
|---|---|---|---|
| `enable` | bool | `false` | run Octoflow |
| `package` | package | `octoflow-rs` of the flake | the binary |
| `webPackage` | package | `web` of the flake | directory with the landing page and `robots.txt`, served by nginx. Its `headers.conf`, when it has one, is included where nginx serves the page: the package of the flake writes a content security policy there, with the hash of the one script of the page. It is apart from `package`, so a change to the page restarts no unit |
| `environment` | attrs of strings | `{}` | environment of every unit, for example `DISPATCH_USER_SKIP_EVENTS` |
| `domain` | string or null | `null` | when set, nginx serves it with ACME: the landing page at `/`, `= /webhook` to the receiver, `/feed` to the readers through a cache, everything else to the readers with buffering off and a 1 h read timeout |
| `webhook.listen` | string | `127.0.0.1:8190` | address of the receiver; systemd holds it |
| `webhook.environmentFile` | path or null | `null` | systemd EnvironmentFile with `WEBHOOK_SECRET=` |
| `webhook.accessLog` | string | `syslog:server=unix:/dev/log` | where nginx logs `/webhook`; the line is the combined format, then `rt=` the seconds the request took, `len=` the bytes received, `uct=` and `uht=` the time to connect to the receiver and to its answer, `ev=` and `id=` the event type and the delivery id that the sender gave in its headers |
| `serve.listen` | string | `127.0.0.1:8191` | address of the first reader |
| `serve.secondListen` | string or null | `127.0.0.1:8192` | address of the second reader; `null` runs one reader |
| `firstSequence` | positive integer | `1` | the sequence of the first event of a data directory that has none; see [Import an older archive](../how-to/import-an-archive.md) |
| `memoryMax` | attrs of strings | `ingest = "256M"`, `serve = "1G"`, `archive = "128M"`, `compact = "1G"` | systemd `MemoryMax` of each unit, by its command, with no swap |
| `retentionDays` | integer | `30` | days that a file stays on the disk after it is in the bucket; `0` keeps all |
| `site.title` | string | `Octoflow` | name of the deployment on the landing page and in feed titles |
| `site.intro` | string or null | `null` | introduction on the landing page |
| `site.streams` | attrs of strings | `{}` | streams that the landing page offers first, as label to SSE route; also the feeds of `/feeds.opml` |
| `s3.bucket` | string or null | `null` | bucket of the backup; the backup runs only when it is set |
| `s3.endpoint` | string or null | `null` | for a store that is not AWS |
| `s3.region` | string | `auto` | |
| `s3.keyPrefix` | string or null | `null` | first path element of the packed files; needed with `s3.bucket`. No default: a host with a backup must keep the prefix that it had |
| `s3.environmentFile` | path or null | `null` | EnvironmentFile with `AWS_ACCESS_KEY_ID=` and `AWS_SECRET_ACCESS_KEY=` |
| `s3.daily.enable` | bool | `false` | write one Parquet file per day, on a timer |
| `s3.daily.prefix` | string or null | `null` | first path element of the daily files; the default is `keyPrefix` with `-daily` |
| `s3.daily.onCalendar` | string | `*-*-* 03:00:00 UTC` | when the daily file is written |
| `metricsListen` | attrs of strings | `rs-ingest = "127.0.0.1:9190"`, `rs-serve = "127.0.0.1:9191"`, `rs-serve-2 = "127.0.0.1:9193"`, `rs-archive = "127.0.0.1:9192"` | `/metrics` address of each unit; an empty string disables it |
| `metricsTargets` | attrs of strings, read-only | | the entries of `metricsListen` for the units of this configuration: no `rs-archive` without a bucket, no `rs-serve-2` without a second reader, and no other key |

## Units

| Unit | Runs | Notes |
|---|---|---|
| `octoflow-rs-ingest.socket` | | holds `webhook.listen`, so a delivery waits while the receiver starts again |
| `octoflow-rs-ingest.service` | `octoflow-rs ingest` | a deploy restarts it and leaves the socket open |
| `octoflow-rs-serve.service` | `octoflow-rs serve` | ready when its index is loaded |
| `octoflow-rs-serve-2.service` | `octoflow-rs serve` | a deploy leaves it alone; the first reader starts it again when the first one is ready |
| `octoflow-rs-archive.service` | `octoflow-rs archive` | only with `s3.bucket` |
| `octoflow-rs-compact.timer`, `.service` | `octoflow-rs compact` | only with `s3.daily.enable` |

The units run as the dynamic user `octoflow-rs` and share
`/var/lib/octoflow-rs`. The readers have it read-only. The receiver and
the readers reach only this host; the backup and the daily job reach
the bucket. Each unit has a memory limit, and past it the kernel stops
that unit and no other one.

The names have `rs` in them from the time when these units ran beside
the Go services that they replaced. A new name would be a new data
directory.

## Options from before

| Old option | Now |
|---|---|
| `shadow.ingestListen`, `shadow.serveListen`, `shadow.secondServeListen` | `webhook.listen`, `serve.listen`, `serve.secondListen` |
| `shadow.firstSequence`, `shadow.memoryMax`, `shadow.retentionDays`, `shadow.package` | the same name without `shadow.` |
| `shadow.s3KeyPrefix`, `shadow.s3DailyPrefix` | `s3.keyPrefix`, `s3.daily.prefix` |
| `shadow.enable`, `shadow.alone`, `shadow.serveReads`, `shadow.receiveFirst`, `natsUrl`, `nats.enable`, `sse.listen`, `publicIngest.*` | removed; a configuration that sets one gets an error that says so |

An old name in the first three rows still works and gives a warning.

When you move a host from the old names, set the three values that its
data depends on to what they were: `firstSequence`, `s3.keyPrefix` (the
value of `shadow.s3KeyPrefix`, or `github-events-rs` if it was not set)
and `s3.daily.prefix` (the value of `shadow.s3DailyPrefix`, if it was
set). Four option names had another meaning before, for the Go
services: `package`, `webhook.listen`, `s3.keyPrefix` and
`s3.daily.prefix`. A value from that time must go: put the value of the
Rust system in its place, or leave the option out for its default. A
host that set `webhook.listen` to the address of the Go receiver would
move its receiver there.

## nginx

With `domain` set, nginx terminates TLS and has these locations:

| Location | Goes to | Notes |
|---|---|---|
| `= /webhook` | the receiver | bodies up to 25 MB; its own log format; no rate limit, because GitHub does not retry |
| `= /` | the landing page | a file of `webPackage`, with its content security policy, `X-Content-Type-Options`, `Referrer-Policy` and `Strict-Transport-Security` (180 days) |
| `= /robots.txt` | a file of `webPackage` | keeps crawlers off the API; the feeds stay open for feed readers |
| `/feed` | the readers | a cache of one minute for each feed, compression, at most 10 requests in a second for one address |
| `/` | the readers | no buffering, 1 h read timeout, at most 20 connections and 10 requests in a second for one address |

A reader that starts again refuses the connection, and nginx asks the
other one. A change of the nginx configuration reloads nginx and does
not restart it.

## Test

`checks/nixos.nix` is the VM test of the module; `nix flake check` runs
it.
