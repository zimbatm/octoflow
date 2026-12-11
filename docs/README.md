# Octoflow documentation

The documentation follows [Diátaxis](https://diataxis.fr/): four kinds of
pages, each with one job.

## Tutorials: learn by doing

- [Your first events](tutorials/first-events.md): run everything locally,
  send a signed delivery, and read it as a stream, as a feed and as a
  file.

## How-to guides: get a task done

- [Configure the GitHub webhook](how-to/configure-github-webhook.md)
- [Write a consumer](how-to/write-a-consumer.md)
- [Stream events to a browser](how-to/stream-to-a-browser.md)
- [Deploy on NixOS](how-to/deploy-on-nixos.md)
- [Query the Parquet files](how-to/query-the-parquet-archive.md)
- [Publish a public dataset](how-to/publish-a-public-dataset.md): one Parquet file per day over HTTPS
- [Restore a host from the bucket](how-to/restore-from-the-archive.md)
- [Import an older archive](how-to/import-an-archive.md)
- [Wipe events](how-to/wipe-events.md)
- [Troubleshoot](how-to/troubleshoot.md)

## Reference: look things up

- [Configuration](reference/configuration.md): every setting of every command
- [Command line](reference/cli.md)
- [Event format](reference/event-format.md): the JSON message, the packed file and the daily file
- [SSE API](reference/sse-api.md) and its [OpenAPI description](reference/sse-openapi.yaml)
- [Atom feeds](reference/feeds.md): each route for a feed reader
- [Metrics](reference/metrics.md)
- [NixOS module](reference/nixos-module.md)
- [GitHub event types](reference/github-event-types.md)

## Explanation: understand the design

- [Architecture](explanation/architecture.md): one receiver, one data directory, readers that follow it
- [Delivery guarantees](explanation/delivery-guarantees.md): what can be lost, repeated or late
