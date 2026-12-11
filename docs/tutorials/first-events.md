# Your first events

In this tutorial you run Octoflow on your machine, send it a GitHub
delivery, and read that event three ways: as a stream, as a feed and as
a Parquet file. It takes about ten minutes. You need Nix with flakes;
everything else comes from the development shell of the repository.

## 1. Enter the development shell

```bash
git clone https://github.com/zimbatm/octoflow
cd octoflow
cp .env.example .env
nix develop
```

The shell has the Rust tools, `rustfs` (a local S3 store), `hivemind`
and `duckdb`, and it loads `.env`. The example file sets
`WEBHOOK_SECRET=change-me`, the data directory `.data/octoflow` and the
local store.

## 2. Start the units

```bash
hivemind
```

Hivemind runs the Procfile: the local S3 store, the receiver on
`127.0.0.1:8190`, a reader on `127.0.0.1:8191` and the backup. The first
start compiles the binary, which takes some minutes. Then you see:

```
ingest  | ingest: listening on 127.0.0.1:8190
serve   | serve: listening on 127.0.0.1:8191
```

## 3. Send a delivery

In a second shell, also in `nix develop`:

```bash
./scripts/test-webhook.sh
```

The script signs a sample `pull_request` event with `WEBHOOK_SECRET` and
posts it to the receiver, as GitHub would. The receiver answers
`stored`. Send it two or three times: each run has a new delivery id.

## 4. Read it as a stream

```bash
curl -N 'http://127.0.0.1:8191/events?last=5'
```

```
retry: 5000

event: connected
data: {"after":0,"status":"connected","stream_id":"events"}

id: 1
data: {"id":"test-1796000000","event":"pull_request","action":"opened", ...
```

The connection stays open. Run the script again in the other shell and
the event appears at once. Stop `curl` with Ctrl-C.

The same event is on the route of its repository, of its user and of its
pull request:

```bash
curl -N 'http://127.0.0.1:8191/events/repo/test-org/test-repo?payload=none'
curl -N 'http://127.0.0.1:8191/events/pr/111/7?payload=none'
```

## 5. Go on where you stopped

Each event has an `id`. Send the last one that you have, and the stream
goes on after it:

```bash
curl -N -H 'Last-Event-ID: 1' 'http://127.0.0.1:8191/events?payload=none'
```

This is how a consumer loses no event across a restart; see
[Write a consumer](../how-to/write-a-consumer.md).

## 6. Read it as a feed

```bash
curl 'http://127.0.0.1:8191/feed/pr/test-org/test-repo/7'
```

An Atom document with one entry for each event:
`PR #7 opened by test-user: Test PR`. A feed reader can follow it. See
[Atom feeds](../reference/feeds.md).

## 7. Read it as a file

The receiver packs its log into a Parquet file every five minutes, and
the backup uploads that file. Wait for the line of the backup in the
hivemind output, then:

```bash
ls .data/octoflow/parquet/
duckdb -c "select id, event, action, repository, received_at from '.data/octoflow/parquet/*.parquet'"
```

The same file is in the local bucket, under `github-events/`. One file
per day for a public dataset comes from `compact`:

```bash
cargo run --manifest-path rs/Cargo.toml -- compact --day "$(date -u +%F)"
```

See [Query the Parquet files](../how-to/query-the-parquet-archive.md).

## 8. Open the landing page

Open `web/index.html` in a browser with the address of the reader:

```
file:///path/to/octoflow/web/index.html?sse=http://127.0.0.1:8191
```

It shows the events live, and gives the stream and feed address of each
organization, repository, user and pull request.

## Where to go next

- [Configure the GitHub webhook](../how-to/configure-github-webhook.md)
  to get real events.
- [Deploy on NixOS](../how-to/deploy-on-nixos.md).
- [Architecture](../explanation/architecture.md) to see how the parts
  fit.
