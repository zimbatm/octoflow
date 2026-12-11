# Restore a host from the bucket

`octoflow-rs restore` downloads the packed files of the bucket that the
disk does not have. Use it for a host that lost its data directory, or
for a new host that takes over.

What comes back is every event that the backup had sent: usually all
but the last minutes before the loss, and less when the backup was
behind. The readers then have the days of
`retentionDays` again, or more if you ask for more.

## 1. Begin with a directory that has no log

`restore` is for a directory that was lost: a new host, or a host after
the loss of its disk. Stop the receiver, with its socket, before the
first delivery reaches it:

```console
# systemctl stop octoflow-rs-ingest.socket octoflow-rs-ingest.service
```

The command refuses a directory that has a log segment in `wal/`, also
an empty one: the receiver must not write while the files arrive. A
receiver that ran, even for a moment, leaves a segment. On a new host
that has no event of its own, remove `wal/`, `state/clean`, `clean` and `state/first.sequence` after the
stop. Without those marks the first start after the restore skips one
million sequences, so it gives no sequence that a client saw from the
host before, and the lowest sequence of the directory is that of the
restored files. On a host
that has events of its own, there is nothing to restore; do not remove
its log.

Deliveries of this time are lost, so do not wait long.

## 2. Look first

Run the command with the settings of the units: `OCTOFLOW_DATA_DIR`,
`S3_BUCKET`, `S3_ENDPOINT`, `AWS_REGION`, `S3_KEY_PREFIX` and the S3
credentials. See [Command line](../reference/cli.md#tools) for a way to
do that under systemd.

```console
$ octoflow-rs restore --from 2026-11-10 --dry-run
```

`--from` takes only the files of that day and later. Without it, the
command takes all that the bucket has under the prefix.

## 3. Restore

```console
$ octoflow-rs restore --from 2026-11-10
```

A run that stops is run again; it takes the files that are still
missing.

The last line says how many files came and how many were there
already. Do not start the units when both are 0, as with a wrong prefix or a `--from` after the last
day of the archive: on a directory with no file, the receiver begins
at its first sequence again, which the lost directory gave already.

## 4. Start the units

```console
# systemctl start octoflow-rs-ingest.socket octoflow-rs-ingest.service
# systemctl restart octoflow-rs-serve
```

The receiver goes on after the last sequence of the files, with
1,000,000 sequences left out, as after any stop that was not clean.

A client that comes back with an id from before the loss goes on with
the first event after it, when its id is in the range that the
restored directory knows: not below the sequence in front of its first
file, and less than
1,000,000 above its last event. Any other id starts at the live end
with `"reset": true`. That is so after a restore of only the newest
days (`--from`), for a client that was further back, and when the lost
part was more than 1,000,000 events. Tell the consumers of a host that
was restored that their place can be lost.

## Limits

- The events since the last file that the backup had sent are lost:
  the open log segment, and the files that waited for the upload.
- `restore` reads the packed files of this system. For the daily files
  of another archive, see [Import an older archive](import-an-archive.md).
- The files of a day that a [wipe](wipe-events.md) changed come back as
  the wipe left them.
