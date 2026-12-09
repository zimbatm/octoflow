# Run the Rust rewrite in shadow mode

`rs/` holds a rewrite of Octoflow without NATS. Shadow mode runs it
beside the services on the same deliveries, so that its results can be
compared before it serves anything.

## What runs

```nix
services.octoflow.shadow.enable = true;
```

| Unit | Command | Does |
|---|---|---|
| `octoflow-rs-ingest` | `octoflow-rs ingest` | receives a copy of each delivery, appends it to a log segment, packs closed segments into Parquet files |
| `octoflow-rs-serve`, `octoflow-rs-serve-2` | `octoflow-rs serve` | the SSE routes, from the files; two readers on two ports, so that one answers while the other starts again |
| `octoflow-rs-archive` | `octoflow-rs archive` | uploads each Parquet file to `shadow.s3KeyPrefix`, removes files older than `shadow.retentionDays` from the disk |

The three share only `/var/lib/octoflow-rs`. nginx sends the copy with
`mirror` and drops the answer. It gives the shadow 1 second to connect
and 2 seconds to answer.

## Two readers

The readers build the same index from the same files, so both give an
event the same sequence. A client that loses its stream on one resumes
on the other with `Last-Event-ID`.

systemd stops every unit of a restart before it starts one, so a
restart of both readers would leave a moment with none. A deploy
restarts only the first reader. When that one is ready, with its index
loaded, it starts the second one again, if the second one runs an older
package or older settings. A crash of the first reader does not touch
the second.

Each unit has a memory limit, `shadow.memoryMax`, and no swap. Past it
the kernel stops that unit and systemd starts it again. For a reader,
the other one answers meanwhile.

A reader takes about 50 bytes for each event in its index: 260 MB for
30 days of nixpkgs. With 1,000 streams, 600 of them with a replay of
1,000 events, and 500 live events in a second, it took 300 MB. At most
4 reads of stored events run at a time, and at most 16 replays with
payloads hold a chunk of about 4 MiB, so many clients that replay
together wait for each other and do not add memory. A client that
reads slowly holds its chunk meanwhile.

The receiver keeps its socket through a deploy: systemd holds the
deliveries until the new process takes them. Only a change of the
socket unit itself closes it, for about a second.

## Send the reads to the shadow

`shadow.serveReads = true` makes nginx send the SSE API of `domain` to
the two readers and no longer to the SSE server of the services. A
reader that starts again refuses the connection, and nginx asks the
other one.

The event ids of the shadow are not the ids of the services. A browser
comes back by itself with the last id that it saw. A reader of the
shadow goes on from an id only when its data directory gave it: not
below the lowest sequence that the directory ever had, and not far
after its last event. For any other id,
as that of the services at the switch, the stream begins at the live
end, and its `connected` frame has `"reset": true`. The client misses
the events between its last one and the switch, once. It does not get
the whole history.

`shadow.serveReads = false` goes back. The SSE server of the services
then gets ids of the shadow, which are above all of its own.

## Make the shadow the first receiver

By default the receiver of the services answers GitHub, and nginx
sends a copy of each delivery to the shadow. A copy has two seconds; a
copy that fails is an event that the services have and the readers of
the shadow do not.

`shadow.receiveFirst = true` turns it around: the receiver of the
shadow answers GitHub, and the receiver of the services gets the copy,
so the services keep their stream and their archive.

- The receiver of the shadow keeps its socket when it starts again. A
  deploy refuses no delivery; the receiver of the services refuses
  them for the moment of its restart.
- What the readers of the shadow serve does not depend on a copy.
- When the receiver of the services is down, GitHub sees nothing of
  it. When the receiver of the shadow is down with its socket, GitHub
  gets a `502`, and does not send the delivery again.

Set it with `shadow.serveReads`, or after it. `shadow.receiveFirst =
false` goes back.

## Run the shadow by itself

`shadow.alone = true` is the end of the rollout: the Go services and
NATS do not run any more. The receiver of the shadow answers GitHub,
its readers serve the SSE API, its backup and its daily timer go on,
and nginx makes no copy of a delivery.

- Set it when the daily files of both systems had the same events for
  some days; see [Compare](#compare).
- The data of NATS on the disk and the objects of the services in the
  bucket stay where they are. Remove them by hand when they are of no
  more use.
- `shadow.s3DailyPrefix` says where the daily files of the shadow go.
  They have the columns of the daily files of the services. With the
  prefix of the services, `s3.daily.prefix` or `s3.keyPrefix` with
  `-daily` appended, the one series of daily files goes on.
- `metricsTargets` then has the units of the shadow only. Alerts and
  dashboards that read the metrics of the services need the job names
  of the shadow.
- `shadow.alone = false` starts the services and NATS again. They have
  no events from the time between.

## Compare

The shadow units export the metrics of the services under the same
names, each on its own address in `metricsListen`:

| Unit | Address | Same names as | Its own |
|---|---|---|---|
| `octoflow-rs-ingest` | `rs-ingest`, `127.0.0.1:9190` | `octoflow_webhook_requests_total`, `octoflow_webhook_request_duration_seconds`, `octoflow_webhook_payload_size_bytes` | `octoflow_wal_next_sequence`, `octoflow_pack_files_total`, `octoflow_pack_failures_total` |
| `octoflow-rs-serve` | `rs-serve`, `127.0.0.1:9191` | `octoflow_sse_clients`, `octoflow_sse_events_sent_total`, `octoflow_stream_messages`, `octoflow_stream_first_event_timestamp_seconds`, `octoflow_stream_last_event_timestamp_seconds` | `octoflow_store_files`, `octoflow_store_segments`, `octoflow_sse_replay_failures_total` |
| `octoflow-rs-archive` | `rs-archive`, `127.0.0.1:9192` | | `octoflow_archive_files_uploaded_total`, `octoflow_archive_bytes_uploaded_total`, `octoflow_archive_failures_total`, `octoflow_archive_files_removed_total`, `octoflow_archive_cursor_sequence`, `octoflow_archive_files_waiting` |

They are in `metricsTargets`, so a scrape of every target gets them.
One query then shows both by the label of the scrape, for example the
deliveries stored per minute:

```promql
sum by (job) (rate(octoflow_webhook_requests_total{status="success"}[5m])) * 60
```

A rule that sums one of these names without that label counts each
delivery twice while the shadow runs: give it the job of the service.

The status `store_error` of the shadow is `publish_error` in the
services. The same route on both servers:

```console
$ curl -sN 'http://127.0.0.1:8181/events/repo/NixOS/nixpkgs?last=5&payload=none'
$ curl -sN 'http://127.0.0.1:8191/events/repo/NixOS/nixpkgs?last=5&payload=none'
```

The `id` of each event is the same on both. The SSE `id:` line is not:
each server has its own sequence.

`octoflow-rs compare --data-dir DIR FILE...` compares a data directory
with archive files of the same period by delivery id, for example the
files of the shadow with the daily file of the services. It prints the
deliveries that only one side has, and leaves out two minutes at each
end of the common period.

```console
$ octoflow-rs compare --data-dir /var/lib/octoflow-rs github-events-daily/2026-12-06.parquet
compare: from 2026-12-06T22:51:49.672000Z to 2026-12-06T23:57:59.133000Z
compare: 8330 in the archive files, 8330 in the data directory
compare: 0 only in the archive files
compare: 0 only in the data directory
compare: both sides have the same deliveries
```

`octoflow-rs verify --data-dir DIR FILE...` compares a data directory
with archive files, event by event. It expects the same order, so it
fits a directory that `octoflow-rs replay` filled from those files.

## What can be lost

| Stop | Lost |
|---|---|
| `systemctl stop`, a deploy | nothing; the socket holds the deliveries until the unit is back |
| the process is killed | nothing that got a 200 |
| the host loses power | the deliveries that the kernel had not written yet, some seconds: the receiver does not sync the log. A host that is down loses more than that, because GitHub does not send a delivery again |
| a record of a segment is damaged on disk | that record and the ones after it in the segment; the packer keeps the segment as `*.damaged` |

After a stop that was not clean, the next start leaves 1,000,000
sequences unused. A client may have seen events that the disk then
lost, and their sequences must not name other events.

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

## What the shadow does better

- A replay does not hold the receiver: it reads an index in memory and
  the files, in another process.
- `?ref=` is in the index, so `last=N` with a ref gives the last N
  events of that branch. In the services it is a filter after delivery.
- `since=` and `Last-Event-ID` go back as far as the files on disk,
  `shadow.retentionDays`.
- A delivery that GitHub sends again under the same id is stored once.
  The receiver knows the ids of the last 600,000 to 1,200,000
  deliveries, also after a start.

## Commands beside the units

Each one reads the data directory and the bucket, with the settings of
the units: `OCTOFLOW_DATA_DIR`, `S3_BUCKET`, `S3_ENDPOINT`, `AWS_REGION`,
`S3_KEY_PREFIX` and the S3 credentials. None talks to a unit.

| Command | Does |
|---|---|
| `octoflow-rs compact [--day DATE \| --from DATE [--to DATE]] [--dry-run]` | writes `{S3_KEY_PREFIX}-daily/{YYYY-MM-DD}.parquet` from the packed files on the disk: the events received on that UTC day, sorted by time and then id, each id once, in the columns of the daily file of the services. Without a day, yesterday and the days of the week before it that have no file. A second run writes the same file. With `s3.daily.enable`, the timer `octoflow-rs-compact` runs it at `s3.daily.onCalendar` |
| `octoflow-rs restore [--from DATE] [--dry-run]` | downloads the packed files of the bucket that the disk does not have, for a host that lost its data directory. Stop `octoflow-rs-ingest` first: the command refuses a directory with log segments. The receiver then goes on after the last sequence of the files |
| `octoflow-rs import [--from DATE] [FILE...]` | puts the events of the daily files of the services that are older than those of the shadow in front of them; see [Import the history of the services](#import-the-history-of-the-services) |
| `octoflow-rs wipe [--id a,b] [--event a,b] [--repo ID] [--org ID] [--user ID] [--pr N] [--issue N] [--from DATE [--to DATE]] [--dry-run]` | removes the selected events from the packed files, from their objects in the bucket and from the daily files of their days. Every selector given must match, and one is required |

What a wipe does and does not do:

- A wiped row keeps its place and its time in the file and loses the
  rest, so the sequences of the other events do not move. A client that
  resumes after a wiped sequence misses nothing.
- `octoflow-rs-serve` sees the new file and takes the events out of its
  index; no restart is necessary.
- For each file the object in the bucket changes first and the file on
  the disk after it. A wipe that stops, for example when the bucket
  does not answer, has changed nothing that a second run does not find
  again; run it again until it ends without an error.
- A day that has no event left has no daily file: the wipe removes it.
- `compact`, `restore` and `wipe` take a lock on the data directory,
  so one of them runs at a time. The backup sends no file and removes
  none while one of them runs.
- A wipe finds the events that are on the disk. For an event that only
  the bucket still has, older than `shadow.retentionDays`, run `restore
  --from` for its days into an empty directory, and the wipe on that
  directory.
- An event that is still in a log segment is not wiped. The command
  says how many there are and ends with an error; run it again after
  the segment is packed, five minutes at most.
- `--pr N` takes the events of the pull request and the CI events that
  name it. A CI event that is on the route only by its head commit
  stays; select it with `--id`.
- `--user ID` takes every event that involves the user, as the user
  route shows them.
- The files of the Go services, in `s3.keyPrefix`, are not touched. Run
  `octoflow wipe` for those.

## Import the history of the services

The shadow has the events since its first start. `octoflow-rs import`
puts the events from before that in front of them, from the daily
files of the services in the bucket (`{s3.keyPrefix}-daily`), so that
`since=` and `last=N` go as far back as on the SSE server.

A sequence is the place of an event in time, so the history needs
sequences below the first event of the shadow. An import does not move
the events that are there. It needs room below them:

- `shadow.firstSequence`, for example `1000000000`, is the sequence of
  the first event of a data directory that has none. Set it before the
  first start.
- A directory that began at sequence 1 has no room. Start a new one:
  stop the units of the shadow, move `/var/lib/octoflow-rs` away, set
  `shadow.firstSequence` and another `shadow.s3KeyPrefix`, and start
  them. The events of the old directory are in the archive of the
  services, so the import brings them back, when their daily file is
  written.

Then, with the settings of the units as for the other commands:

```console
$ octoflow-rs import [--from DATE]
```

It reads the daily files, from 30 days before the first event of the
shadow or from `DATE`, to the day of that first event. It takes about
10 seconds and 60 MB of memory for a day of nixpkgs. The units run
meanwhile:

- It only adds files, the newest first. At each moment the directory
  has a part of the history with no hole.
- Before it adds the first file it writes its plan to
  `state/import.plan`: the first event that was there, and how many
  events it adds. A run that stops is run again with the same source;
  it finishes that plan and decides nothing again. The backup takes no
  file from the disk while a plan is there.
- A run with nothing to add changes nothing.
- The readers see the new files and have the history in their index. A
  stream that is open during the import does not get it; a new request
  does. Start the readers again, one after the other, when it suits: a
  reader that begins with the history links its events as they came.
- The backup begins again at the first file and sends every file, in
  some minutes; the objects that are in the bucket keep their names.
- A file of the history has the age of its events, so it leaves the
  disk after `shadow.retentionDays` as the other files.

What it leaves out, and says in numbers:

- the events from the time that the shadow has, from the millisecond
  of its first event on;
- an event that both have: the archive and the shadow took the first
  events of the shadow each with its own clock, so the ids of the
  first 10 minutes of the shadow are compared;
- an event that comes again within 10 minutes, as in two daily files
  at midnight.

It stops with an error, and changes nothing, when:

- the directory has no event yet: the receiver must have run for five
  minutes;
- the retention took the first files of the directory. The bucket has
  them under their sequences, so the room below the next file is not
  free. Import in the first `shadow.retentionDays` days of a directory;
- a day of the archive is missing between two that are there, or the
  first day that was asked for;
- the files are not in the order of time;
- the room below the first event is too small.

Limits:

- The day of the first event of the shadow must have its daily file.
  The services write it after the day is over, so the import comes a
  day after a start.
- An event of the archive from the time that the shadow has is not
  added, also when the shadow does not have it.
- The daily files of the shadow, `{shadow.s3KeyPrefix}-daily`, do not
  get the history by themselves. Run `octoflow-rs compact --from DATE`
  for the days of the history, before the retention takes their files.
- A directory from a version before this command has no record of its
  lowest sequence, `state/first.sequence`. Start a new one.

`octoflow-rs import FILE...` reads daily files from the disk, oldest
first, in place of the bucket.

## Atom feeds

The readers give each route as an Atom feed under `/feed`, and the list
of the feeds of the site as `/feeds.opml`: see the
[feeds reference](../reference/feeds.md). The Go SSE server has neither.
nginx sends `/feed` where it sends the streams, so the feeds answer once
`shadow.serveReads` is set, and it keeps each feed for a minute.

Every answer of a reader is for every origin, and a reader answers the
`OPTIONS` request that a browser sends before a request with
`Last-Event-ID` or `If-None-Match`.

## What the shadow does not do yet

- `refused` in `/status` has the deliveries that the shadow refused,
  not those of the receiver in front of GitHub.
- It has no reader of the public Events API (`octoflow public-ingest`).
- `restore` gets the files of the shadow back. It does not read the
  archive of the Go services; `import` does that.
- Packed files that a version before the user and link columns wrote
  do not have them. Their events are on the repository and organization
  routes, and miss on the user routes and as CI events of a pull
  request, until the files leave the disk. A new data directory at the
  switch avoids it.
- A CI event gets the pull requests of its head commit when it enters
  the index. If its pull request event enters later, which only a
  reader that was behind can see, the link comes with the next start.
