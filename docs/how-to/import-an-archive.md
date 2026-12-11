# Import an older archive

`octoflow-rs import` puts the events of an archive of daily files in
front of the events of a data directory. Use it when a new data
directory begins and an older archive has the time before it: after a
move from another system, or after a loss that
[`restore`](restore-from-the-archive.md) does not cover.

After it, `since=` and `last=N` of the streams go back into that
history.

## 1. Leave room below the first event

A sequence is the place of an event in time, so the history needs
sequences below the first event of the directory. Set, before the first
start of a directory:

```nix
services.octoflow.firstSequence = 1000000000;
```

A directory that began at sequence 1 has no room. Start a new one: stop
the units, move `/var/lib/octoflow-rs` away, set `firstSequence` and
another `s3.keyPrefix`, and start them.

## 2. Wait for the daily file of the first day

The import ends at the first event of the directory. The archive must
have the daily file of that day, so the import comes a day after the
start.

## 3. Import

With the settings of the units, see
[Command line](../reference/cli.md#tools):

```console
$ octoflow-rs import
$ octoflow-rs import --from 2026-11-02
```

It reads the daily files under `S3_SOURCE_DAILY_PREFIX`
(`github-events-daily`), from 30 days before the first event of the
directory or from `DATE`. A day of nixpkgs takes about 10 seconds and
60 MB of memory. `octoflow-rs import FILE...` reads daily files from
the disk, oldest first, in place of the bucket.

The units run meanwhile:

- It only adds files, the newest first. At each moment the directory
  has a part of the history with no hole.
- Before it adds the first file it writes its plan to
  `state/import.plan`. A run that stops is run again with the same
  source; it finishes that plan. The backup takes no file from the disk
  while a plan is there.
- The readers see the new files. A stream that is open during the
  import does not get the history; a new request does.
- The backup begins again at the first file and sends every file.
- A file of the history has the age of its events, so it leaves the
  disk after the retention as the other files.

## What it leaves out

It says each of these in numbers:

- the events from the time that the directory has, from the millisecond
  of its first event on;
- an event that both have. The archive and the directory took the first
  events each with its own clock, so the ids of the first 10 minutes of
  the directory are compared;
- an event that comes again within 10 minutes, as in two daily files at
  midnight.

## When it refuses

It stops with an error, and changes nothing, when:

- the directory has no event yet;
- the retention took the first files of the directory. Import in the
  first days of a directory;
- a day of the archive is missing between two that are there, or the
  first day that was asked for;
- the files are not in the order of time;
- the room below the first event is too small.

## After it

The daily files of this system do not get the history by themselves.
When the older archive is under another prefix than `s3.daily.prefix`,
run `octoflow-rs compact --from DATE --to DATE` for the whole days of the
history, before the retention takes their files. Give only days that
the disk has whole: for a day without a file, `compact` does not know
whether the disk has all of it. When both use the same prefix,
the files are there already.
