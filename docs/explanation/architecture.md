# Architecture

Octoflow is one binary and one data directory. A receiver writes the
deliveries of GitHub into the directory. Readers follow the directory
and serve it. A backup copies it to a bucket. The processes share only
the files.

```
GitHub ── POST /webhook ──> receiver ──> wal/      log segments
                                          │ every 5 minutes, or 64 MiB
                                          v
                                        parquet/  packed files
                                          │
                      ┌───────────────────┼───────────────────┐
                      v                   v                   v
                   readers             backup            daily job
             SSE streams, feeds    S3: packed files    S3: one file per day
```

## The receiver

`octoflow-rs ingest` takes a delivery in these steps:

1. It checks the headers. A delivery with no signature, or with one
   that has not the form of a signature, is refused before its body is
   read, and so is one that says that it is larger than 25 MB.
2. It reads the body, checks the signature against it, and checks that
   it is JSON.
3. It gives the delivery the next **sequence** and appends it to the
   open log segment in `wal/`.
4. It answers GitHub with 200.

A delivery that GitHub sends again under the same delivery id is
answered with 200 and stored once. The receiver knows the ids of the
last 600,000 to 1,200,000 deliveries, also after a start.

Every 5 minutes, or at 64 MiB, the receiver closes the segment and packs
it into one Parquet file in `parquet/`, named with the first and the last
sequence that it holds. Then it removes the segment.

systemd holds the port of the receiver. A delivery that arrives while
the receiver starts again waits in the socket, so a deploy refuses no
delivery.

## The sequence

Each event has one sequence, a number that rises with the time of
arrival. It is the `id:` of the event in a stream, and a file name says
which sequences the file holds. A row of a packed file has the sequence
of the first row plus its place in the file.

A sequence never names two events:

- A wiped event keeps its row and its sequence, and loses its content.
- After a stop that was not clean, the receiver leaves 1,000,000
  sequences unused. A client may have seen an event that the disk then
  lost, and its sequence must not name another event.

## The readers

`octoflow-rs serve` builds an index in memory from the packed files and
the open segment: for each event its sequence, time, organization,
repository, type and git ref, and lists of the events of each user,
pull request and issue. It follows the directory with inotify, so a new
event is in a stream some milliseconds after the receiver wrote it.

A request reads the index to find its events, and the files to get
them. The index takes about 50 bytes for each event: 260 MB for 30 days
of nixpkgs. It has no payloads.

Two readers run on two ports. They build the same index from the same
files, so both give an event the same sequence, and a client that loses
its stream on one resumes on the other. A deploy restarts the first
reader, and the second one only when the first one is ready.

The readers have limits, so that many clients do not take the memory of
the host: 1,000 streams for each reader, 4 reads of stored events at a
time, and 16 replays that hold a chunk of about 4 MiB of payloads.

The readers know a name (an organization, a repository, a user) from
the events that they indexed. They do not ask GitHub.

## The backup and the daily file

`octoflow-rs archive` uploads each packed file to the bucket, under
`{prefix}/{YYYY}/{MM}/{DD}/{first}-{last}.parquet`. It keeps the
sequence of the last file that it sent in `state/archive.cursor`. A
file leaves the disk when it is in the bucket and older than the
retention, 30 days by default. Without a bucket no file leaves the
disk.

`octoflow-rs compact` runs once a day. It writes the events of one UTC
day into one file, `{daily prefix}/{YYYY-MM-DD}.parquet`, sorted and
with each delivery id once. This is the file for a
[public dataset](../how-to/publish-a-public-dataset.md).

## The data directory

| Path | Content | Written by |
|---|---|---|
| `wal/` | the open log segment | the receiver |
| `parquet/` | the packed files | the receiver; `wipe`, `restore` and `import` by hand |
| `state/first.sequence` | the lowest sequence that the directory ever gave | the receiver, `import` |
| `state/archive.cursor` | the last sequence that is in the bucket | the backup |
| `state/refused.log` | the times of the refused deliveries, for `/status` | the receiver |
| `state/import.plan` | an import that is not finished | `import` |

The readers have the directory read-only.

## Why no broker and no database

The first Octoflow had a message broker between the receiver and the
other services. The broker held the events in memory maps, and took up
to 6.5 GB for a month of nixpkgs. A replay made it read its stream,
and it stored no new event meanwhile.

The events are a log: they arrive in order, and nothing changes them
later. Files that are written once fit that, and the operating system
caches them. A reader that needs an old event reads a file; it asks no
other process, and it holds no one.

## Numbers

On one host with nixpkgs as its source, about 180,000 events a day:

| | |
|---|---|
| Answer to GitHub | 1 to 3 ms |
| Receiver memory | less than 100 MB |
| Reader memory | about 200 MB each, for 30 days in the index |
| Disk | about 30 MB a day of packed files |
| A day of events as one file | about 45 MB |
| 1,000 streams, 600 with a replay of 1,000 events, 500 live events in a second | a reader took 300 MB |

## Models

`rs/spec/` has two [Quint](https://quint-lang.org) models of the parts
where an error loses or repeats events:

| Model | Covers | Invariants |
|---|---|---|
| `wal.qnt` | append, sync, rotate, pack, remove, and a start after a clean stop, a kill and a power loss | no delivery with a 200 is lost without a power loss; a power loss loses only what was not synced; a sequence never names two events, on disk or for a client |
| `handover.qnt` | one client that reads the history and then the live events, with a channel that drops messages | the client gets every event of its route up to its cursor, once, in order |

```console
$ cd rs/spec
$ quint run wal.qnt --invariant=safe --max-steps=50 --max-samples=200000
$ quint run handover.qnt --invariant=safe --max-steps=60 --max-samples=200000
```

`quint run` tries random runs; it is a search for an error, not a proof.
