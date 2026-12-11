# Deploy on NixOS

The flake exports `nixosModules.default`. It runs the receiver, two
readers, the backup and the daily job as systemd units, and nginx with
ACME in front of them.

## 1. Import the module

In `flake.nix`:

```nix
inputs.octoflow.url = "github:zimbatm/octoflow";
```

In the configuration of the host:

```nix
imports = [ inputs.octoflow.nixosModules.default ];
```

## 2. Provide the secrets

The units read secrets from systemd `EnvironmentFile`s, so they never
enter the Nix store. With sops-nix or agenix, create:

- `octoflow-webhook`: `WEBHOOK_SECRET=...`
- `octoflow-s3`: `AWS_ACCESS_KEY_ID=...` and `AWS_SECRET_ACCESS_KEY=...`

## 3. Configure the service

```nix
# nginx gets a certificate for `domain` with ACME
security.acme = {
  acceptTerms = true;
  defaults.email = "you@example.org";
};
networking.firewall.allowedTCPPorts = [ 80 443 ];

services.octoflow = {
  enable = true;
  domain = "events.example.org";
  webhook.environmentFile = config.sops.secrets.octoflow-webhook.path;
  site.streams."example/repo" = "/events/repo/123456";
  s3 = {
    bucket = "octoflow";
    endpoint = "https://fsn1.your-objectstorage.com";
    region = "fsn1";
    keyPrefix = "github-events";
    environmentFile = config.sops.secrets.octoflow-s3.path;
    daily.enable = true;
  };
};
```

- Without `s3.bucket` there is no backup, and no file leaves the disk.
- `s3.keyPrefix` is the place of the backup in the bucket. Choose it
  once and keep it.
- `domain` enables nginx: `/webhook` goes to the receiver, `/feed` to
  the readers through a cache of one minute, and the rest to the
  readers with buffering off.
- The options are in [NixOS module](../reference/nixos-module.md).

## 4. Keep the data directory

The events are in `/var/lib/octoflow-rs` (systemd keeps it under
`/var/lib/private`). On a host whose root does not survive a boot, keep
that directory. A receiver that starts with an empty directory counts
its sequences from the start again, and writes over its own objects in
the bucket.

A directory that begins again, after a loss that
[`restore`](restore-from-the-archive.md) did not repair, needs another
`s3.keyPrefix`.

## 5. Point GitHub at it

Follow [Configure the GitHub webhook](configure-github-webhook.md) with
`https://events.example.org/webhook` as the payload URL.

## 6. Check the units

```bash
systemctl status 'octoflow-rs-*'
journalctl -u octoflow-rs-ingest -f
curl -s http://127.0.0.1:9190/metrics | grep octoflow_webhook_requests_total
curl -s http://127.0.0.1:9191/metrics | grep octoflow_stream_messages
curl -s https://events.example.org/stats
```

Each unit has Prometheus metrics on its own loopback port, see
[Metrics](../reference/metrics.md). `services.octoflow.metricsTargets`
has the addresses that exist with your configuration, for a scrape
configuration written in Nix.

## 7. A deploy

A deploy with new settings or a new version loses nothing:

- The receiver starts again, and systemd holds its port meanwhile. A
  delivery of that moment waits.
- The first reader starts again, and the second one only after the
  first one has its index. A client that loses its stream comes back to
  the other reader with its last id.

## 8. Run the VM test

`nix flake check` builds the package and boots a VM with this module. It
delivers signed events, reads them as streams and feeds, deploys under
load, cuts the power, wipes, restores and imports. Run it before you
upgrade a host.
