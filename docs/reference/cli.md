# Command line

One binary, `octoflow-rs`. Three commands run as units; the others are
tools that an operator runs by hand, with the settings of the units.
The settings of a deployment are also environment variables; see
[Configuration](configuration.md). The flags of one run, as `--day`,
`--dry-run`, `--to` and `--rate`, are flags only.

## Units

| Command | Does |
|---|---|
| `octoflow-rs ingest` | the receiver. `POST /webhook` and `GET /health` on `--listen`. It writes the deliveries to the data directory and packs them |
| `octoflow-rs serve` | a reader. The [SSE API](sse-api.md) and the [feeds](feeds.md) on `--listen`, from the data directory |
| `octoflow-rs archive` | the backup. It uploads each packed file to the bucket, and removes the files that are in the bucket and older than `--retention-days` from the disk |

## Tools

Each tool reads the data directory, and the bucket when it has one. None
talks to a unit. `compact`, `restore`, `wipe` and `import` take a lock on
the data directory, so one of them runs at a time, and the backup sends
and removes no file meanwhile.

A tool that works on the packed files in the bucket needs `--prefix`
(`S3_KEY_PREFIX`) and has no default for it: with a wrong prefix it
would work on the objects of another data directory.

| Tool | Needs |
|---|---|
| `restore`, `wipe` with a bucket | `S3_KEY_PREFIX`; `wipe` also takes the daily prefix |
| `compact` | the daily prefix: `S3_DAILY_PREFIX`, or `S3_KEY_PREFIX` to make it from |
| `import` from the bucket | the bucket settings; `S3_SOURCE_DAILY_PREFIX` when the older archive is not under `github-events-daily` |
| `wipe` without a bucket, `import FILE...` | no bucket and no prefix: they work on the disk only | Run a tool with the settings of the
units, for example:

```console
# systemctl show octoflow-rs-compact -p ExecStart -p Environment -p EnvironmentFiles
```

That prints the path of the binary, the settings (the data directory,
the bucket, the endpoint, the region, both prefixes) and the file with
the credentials. A host without the daily timer has the same in
`octoflow-rs-archive`, but for the daily prefix. With the module, the binary is not on the `PATH`. Run
the tool with all of them, as the user of the units:

```console
# systemd-run --pty -p DynamicUser=yes -p User=octoflow-rs -p StateDirectory=octoflow-rs \
    -p EnvironmentFile=/path/of/the/credentials \
    -E OCTOFLOW_DATA_DIR=/var/lib/octoflow-rs \
    -E S3_BUCKET=... -E S3_ENDPOINT=... -E AWS_REGION=... \
    -E S3_KEY_PREFIX=... -E S3_DAILY_PREFIX=... \
    /nix/store/...-octoflow-rs-0.1.0/bin/octoflow-rs compact --dry-run
```

| Command | Does |
|---|---|
| `compact [--day DATE \| --from DATE [--to DATE]] [--dry-run]` | writes `{daily prefix}/{YYYY-MM-DD}.parquet` from the packed files on the disk and the events that are still in the log: the events received on that UTC day, sorted by time and then id, each id once. Without a day: yesterday, and the days of the week before it that have no file. A second run writes the same rows. It only adds: it removes no file, and it leaves a day alone when the file in the bucket has an event that the disk no longer has (`daily=skipped`), or when the disk has no event of the day (`daily=none`) |
| `restore [--from DATE] [--dry-run]` | downloads the packed files of the bucket that the disk does not have; see [Restore a host](../how-to/restore-from-the-archive.md). The receiver must not run |
| `import [--from DATE] [FILE...]` | puts the events of an older archive of daily files in front of those of the directory; see [Import an older archive](../how-to/import-an-archive.md) |
| `wipe [--id a,b] [--event a,b] [--repo ID] [--org ID] [--user ID] [--pr N] [--issue N] [--from DATE [--to DATE]] [--daily-day DATE,DATE] [--dry-run]` | removes the selected events from the packed files, from their objects in the bucket and from the daily files; see [Wipe events](../how-to/wipe-events.md) |
| `replay --to HOST:PORT [--rate N] FILE...` | sends the events of packed or daily files to a receiver, signed with `WEBHOOK_SECRET`, as GitHub would. For tests and for a new directory |
| `compare [--margin-secs N] FILE...` | compares the data directory with files of the same period, by delivery id, and prints the deliveries that only one side has. It leaves out two minutes at each end of the common period |
| `verify FILE...` | compares the data directory with the files, event by event and in the same order: for a directory that `replay` filled from those files |

## Scripts

| Script | Does |
|---|---|
| `scripts/test-webhook.sh` | posts a signed sample `pull_request` delivery (organization 222, repository 111, pull request 7) to `WEBHOOK_URL` |
| `scripts/create-bucket.sh` | creates `S3_BUCKET` on the local rustfs of the Procfile |

`hivemind` in the devshell runs the Procfile: a local S3 store, the
receiver on `:8190`, a reader on `:8191` and the backup, with the
settings of `.env`.
