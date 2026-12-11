# Configuration

The settings of a deployment, as environment variables and as options.
The [NixOS module](nixos-module.md) sets them for the units. A setting
with no option in the table is read from the environment only.

## All commands

| Variable | Option | Default | Meaning |
|---|---|---|---|
| `OCTOFLOW_DATA_DIR` | `--data-dir` | none, required | the data directory. Every command but `replay` takes it |
| `METRICS_LISTEN_ADDR` | | not set | `ingest`, `serve` and `archive`: address of `/metrics` and `/healthz` of the unit, apart from its public routes; not set, there is none. Each unit needs its own. The receiver also has `/metrics` on `WEBHOOK_LISTEN_ADDR` |

## Receiver: `ingest`

| Variable | Option | Default | Meaning |
|---|---|---|---|
| `WEBHOOK_LISTEN_ADDR` | `--listen` | `127.0.0.1:8180` | address of `POST /webhook`. Under systemd socket activation the unit takes the socket that it is given |
| `WEBHOOK_SECRET` | `--secret` | none | the secret of the GitHub webhooks. The receiver does not start without one |
| `WEBHOOK_ALLOW_UNSIGNED` | | not set | `true` starts the receiver without a secret; it then takes every delivery. For tests only |
| `WEBHOOK_ALLOWED_ORGS` | `--allowed-orgs` | empty | logins, separated by commas; a delivery of another organization gets a 403. Empty accepts all |
| `OCTOFLOW_ROTATE_SECS` | `--rotate-secs` | `300` | a log segment is closed and packed after this time |
| | `--rotate-bytes` | 64 MiB | and at this size |
| `OCTOFLOW_FIRST_SEQUENCE` | `--first-sequence` | `1` | the sequence of the first event of a directory that has none. Above 1 it leaves room below for [`import`](../how-to/import-an-archive.md) |

## Reader: `serve`

| Variable | Option | Default | Meaning |
|---|---|---|---|
| `SSE_LISTEN_ADDR` | `--listen` | `127.0.0.1:8181` | address of the SSE API and the feeds |
| `SITE_TITLE` | | `Octoflow` | name of the deployment, on the landing page and in feed titles |
| `SITE_INTRO` | | not set | introduction on the landing page |
| `SITE_STREAMS` | | empty | streams that the landing page offers first, and the feeds of `/feeds.opml`: `label=/events/repo/1,other=/events/org/2` |
| `DISPATCH_USER_SKIP_EVENTS` | | empty | event types that are on no user route, separated by commas. CI events name a bot, and are most of the events |

## Bucket: `archive`, `compact`, `restore`, `import`, `wipe`

Not every command takes every setting; see the table of the tools in
[Command line](cli.md#tools). `archive` has no daily prefix.

| Variable | Option | Default | Meaning |
|---|---|---|---|
| `S3_BUCKET` | `--bucket` | none | the bucket |
| `S3_ENDPOINT` | `--endpoint` | not set | for a store that is not AWS: R2, Hetzner, rustfs |
| `AWS_REGION` | `--region` | `auto` | Hetzner Object Storage expects its location, R2 `auto` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | | | the credentials |
| `S3_KEY_PREFIX` | `--prefix` | none; `archive`, `restore` and a `wipe` with a bucket need it | first path element of the packed files, not empty and with no `/` at an end. A data directory that begins again needs another prefix: the file names have the sequences |
| `S3_DAILY_PREFIX` | `--daily-prefix` | `{S3_KEY_PREFIX}-daily` | first path element of the daily files |
| `OCTOFLOW_RETENTION_DAYS` | `--retention-days` | `30` | `archive`: days that an uploaded file stays on the disk; `0` keeps all |
| `S3_SOURCE_DAILY_PREFIX` | `--source-daily-prefix` | `github-events-daily` | `import`: where the daily files of the older archive are |

## Limits that are not settings

| Limit | Value |
|---|---|
| Body of a delivery | 25 MB, the limit of GitHub |
| Streams of one reader | 1,000 |
| Reads of stored events at a time, in one reader | 4 |
| Replays that hold a chunk of payloads | 16, of about 4 MiB each |
| Entries of a feed | 200 |
| Feeds that one reader builds at a time | 2 |
