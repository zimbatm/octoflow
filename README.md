# Octoflow

Octoflow receives the webhooks of a GitHub organization, keeps every
event, and gives the events to everyone who wants them:

- **live streams** over Server-Sent Events, with replay and resume, for
  all events or for one organization, repository, user, pull request,
  issue or event type;
- **Atom feeds** of the same routes, for a feed reader;
- **Parquet files**, one per day, as a public dataset.

A consumer needs no key and no webhook of its own. It names what it wants
in the URL.

```
GitHub webhooks
      |
   receiver  ----->  log segments  ----->  Parquet files on the disk
 (octoflow-rs ingest)                        |             |
                                           readers       backup
                                (octoflow-rs serve)   (octoflow-rs archive)
                                   |        |              |
                                  SSE     Atom            S3: packed files,
                                streams   feeds           one file per day
```

One binary, `octoflow-rs`, and one data directory. No message broker and
no database.

## Quick start

```bash
cp .env.example .env        # WEBHOOK_SECRET=change-me, a local S3 store
nix develop                 # loads .env
hivemind                    # the receiver, a reader, the backup and rustfs

# in a second shell
WEBHOOK_SECRET=change-me ./scripts/test-webhook.sh
curl -N 'http://127.0.0.1:8191/events?last=5'
curl 'http://127.0.0.1:8191/feed'
```

[Your first events](docs/tutorials/first-events.md) walks through this
in detail.

## Documentation

The [documentation index](docs/README.md) follows Diátaxis:

- **Tutorials**: [Your first events](docs/tutorials/first-events.md)
- **How-to guides**: [configure the GitHub webhook](docs/how-to/configure-github-webhook.md),
  [write a consumer](docs/how-to/write-a-consumer.md),
  [stream to a browser](docs/how-to/stream-to-a-browser.md),
  [deploy on NixOS](docs/how-to/deploy-on-nixos.md),
  [query the Parquet files](docs/how-to/query-the-parquet-archive.md),
  [publish a public dataset](docs/how-to/publish-a-public-dataset.md),
  [restore a host from the bucket](docs/how-to/restore-from-the-archive.md),
  [import an older archive](docs/how-to/import-an-archive.md),
  [wipe events](docs/how-to/wipe-events.md),
  [troubleshoot](docs/how-to/troubleshoot.md)
- **Reference**: [configuration](docs/reference/configuration.md),
  [command line](docs/reference/cli.md),
  [event format](docs/reference/event-format.md),
  [SSE API](docs/reference/sse-api.md),
  [Atom feeds](docs/reference/feeds.md),
  [metrics](docs/reference/metrics.md),
  [NixOS module](docs/reference/nixos-module.md),
  [GitHub event types](docs/reference/github-event-types.md)
- **Explanation**: [architecture](docs/explanation/architecture.md),
  [delivery guarantees](docs/explanation/delivery-guarantees.md)

## Commands

| Command | Does |
|---|---|
| `octoflow-rs ingest` | the receiver: checks the signature, writes the delivery, answers GitHub |
| `octoflow-rs serve` | a reader: the SSE streams, the Atom feeds, `/stats`, `/status` |
| `octoflow-rs archive` | the backup: uploads each packed file to S3, applies the retention |
| `octoflow-rs compact` | writes one Parquet file per day to S3, for a public dataset |
| `octoflow-rs restore` | gets the packed files back from S3, for a host that lost its disk |
| `octoflow-rs import` | puts the events of an older archive in front of those of the directory |
| `octoflow-rs wipe` | removes selected events from the disk, from S3 and from the daily files |
| `octoflow-rs replay`, `compare`, `verify` | tools to feed a receiver from files and to compare the result |

## Development

```bash
cd rs
cargo test          # unit tests, and tests against a real server on a local port
cargo clippy --all-targets
cargo fmt
nix flake check     # the package, and a NixOS VM test of the module
```

## History

Octoflow began as Go services around NATS JetStream. The Rust system in
`rs/` replaced them in December 2026. The daily files of both have the
same columns, so the one series of files goes on.

## License

MIT License; see [LICENSE](LICENSE).
