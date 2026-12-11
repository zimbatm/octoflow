# CLAUDE.md

Guidance for Claude Code when working in this repository.

## Octoflow

Octoflow receives GitHub webhooks, keeps every event in files, and gives
the events out as SSE streams, Atom feeds and Parquet files. One binary,
`octoflow-rs`, in `rs/`, and one data directory; no broker and no
database. docs/README.md is the documentation index (Diátaxis); this
file lists what you need to work here.

It began as Go services around NATS JetStream. They were removed in
December 2026; comments that speak of "the Go services" explain a format
or a name that had to stay the same.

## Commands

```bash
nix develop                  # cargo, clippy, rustfmt, rustfs, hivemind, duckdb; loads .env
cd rs && cargo test          # unit tests, and tests against a real server on a local port
cd rs && cargo clippy --all-targets
cd rs && cargo fmt
hivemind                     # the receiver, a reader, the backup and rustfs: Procfile
nix fmt                      # the Nix files
nix flake check              # the package, and the NixOS VM test of the module
```

After a change of `rs/Cargo.toml`, commit `rs/Cargo.lock`: the package
builds from it.

## The commands of the binary (`rs/src/main.rs`)

Units:

1. `ingest`: the receiver (`ingest.rs`). Checks the signature before it
   reads the body, appends the delivery to a log segment (`wal.rs`),
   answers 200. Stores a delivery id once. Packs each closed segment
   into a Parquet file (`pack.rs`). Under systemd it takes the socket
   that it is given.
2. `serve`: a reader (`sse.rs`, `store.rs`, `feed.rs`). Builds an index
   in memory from the packed files and the open segment, follows the
   directory with inotify, and serves the SSE routes, the feeds,
   `/stats`, `/status`, `/site` and `/health`.
3. `archive`: the backup (`archive.rs`). Uploads each packed file, keeps
   its cursor in `state/archive.cursor`, removes files that are in the
   bucket and past the retention.

Tools, run by hand with the settings of the units (`admin.rs`,
`import.rs`): `compact` (one Parquet file per day), `restore`, `import`,
`wipe`, `replay`, `compare`, `verify`. `compact`, `restore`, `wipe` and
`import` take a lock on the data directory.

## Rules of the design

- A **sequence** names one event for all time. It is the SSE `id`, and
  a file name has the first and the last sequence of its rows. A wiped
  event keeps its row. After an unclean stop the receiver leaves
  1,000,000 sequences unused.
- The receiver answers 200 only after the delivery is in its log.
  GitHub does not retry: nothing in front of the receiver may refuse a
  delivery. systemd holds the socket through a restart.
- The readers write nothing. Two of them serve the same files, so a
  client moves from one to the other with its last id.
- A file leaves the disk only after it is in the bucket.
- All text of an event comes from GitHub users. A feed escapes it, and
  links only to `https://github.com/`.
- `rs/spec/` has Quint models of the log and of the handover from
  history to live events. Change them with the code.

## The data directory

`wal/` (open segment), `parquet/` (packed files,
`{first}-{last}.parquet`), `state/` (`first.sequence`, `archive.cursor`,
`refused.log`, `import.plan`). See docs/explanation/architecture.md.

## Environment variables

See docs/reference/configuration.md and `.env.example`. The main ones:
`OCTOFLOW_DATA_DIR`, `WEBHOOK_SECRET`, `WEBHOOK_LISTEN_ADDR`,
`SSE_LISTEN_ADDR`, `S3_BUCKET`, `S3_ENDPOINT`, `AWS_REGION`,
`S3_KEY_PREFIX` (no default; needed where a command works on the
packed files in the bucket),
`S3_DAILY_PREFIX`, `METRICS_LISTEN_ADDR`.

## Tests

- `cargo test`: each module has unit tests. `sse.rs` starts a real
  server on a local port and asks it over TCP; `store.rs`, `wal.rs`,
  `import.rs` and `admin.rs` work on temporary directories.
- `checks/nixos.nix`: the VM test of the NixOS module. It delivers
  through nginx, deploys under load, cuts the power, wipes, restores
  and imports. Run it for every change of the module or of a unit.

## Scripts

- `scripts/test-webhook.sh`: post a signed sample webhook (org 222, repo 111, PR 7)
- `scripts/create-bucket.sh`: create the bucket on the local rustfs

## Deployment

`modules/nixos/default.nix` exports `services.octoflow`: the units
`octoflow-rs-ingest` (with its socket), `octoflow-rs-serve`,
`octoflow-rs-serve-2`, `octoflow-rs-archive` and `octoflow-rs-compact`,
and nginx in front. The unit names and the data directory
`/var/lib/octoflow-rs` must not change: the sequences of the events are
in that directory.
