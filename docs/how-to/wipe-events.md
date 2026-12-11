# Wipe events

`octoflow-rs wipe` removes selected events from the packed files on the
disk, from their objects in the bucket and from the daily files. Use it
when a delivery carries something that must not stay: a secret pasted
in a comment, a security advisory, a payload of an event type that the
hook should not have sent.

The command cannot take back what already left: a client that got the
event from a stream or a feed, and a copy of a daily file that someone
downloaded. Tell those yourself.

## 1. Use the settings of the units

The command reads the data directory and the bucket: `OCTOFLOW_DATA_DIR`,
`S3_BUCKET`, `S3_ENDPOINT`, `AWS_REGION`, `S3_KEY_PREFIX`,
`S3_DAILY_PREFIX` and the S3 credentials. See
[Command line](../reference/cli.md#tools). Give it the two prefixes of
the units. With another packed prefix it puts the files that it wrote
again under that prefix, and the objects of the units keep the events;
with another daily prefix it finds no daily file, and the daily files of
the units keep the events. It reports no error in either case.

## 2. Select the events

Every selector given must match. At least one is required.

| Flag | Selects |
|---|---|
| `--id a,b` | delivery ids: the `X-GitHub-Delivery` header, the `id` of an event in a stream |
| `--event a,b` | event types |
| `--repo ID` | a repository, by numeric id |
| `--org ID` | an organization, by numeric id |
| `--user ID` | every event that names the account in any place of its payload: an object with a `login` and that `id`. That is the sender, an author, an assignee, a reviewer, a member of a team, and also the owner of the repository. This is more than the user route shows. Count with `--dry-run` first |
| `--pr N`, `--issue N` | a pull request or an issue; combine with `--repo`. `--issue` takes the events of the issue, its comments, and the events on its relations to other issues (dependencies, sub-issues). `--pr` takes the events of the pull request, the comments in its conversation, its review threads and the CI events that name it. A CI event that is on the route only by its head commit stays; select it with `--id` |
| `--from DATE`, `--to DATE` | UTC days, inclusive, by `received_at`; `--to` needs `--from` |
| `--daily-day DATE,DATE` | no selector: days whose daily file the wipe searches in any case. See "After a lost disk" |

## 3. Count first

```console
$ octoflow-rs wipe --repo 4542716 --pr 1234 --dry-run
```

It prints how many events match in the packed files on the disk, and changes no event, no object and
no pending wipe.

## 4. Wipe

```console
$ octoflow-rs wipe --repo 4542716 --pr 1234
```

Run it again, with the same selector and the same settings, until it
ends without an error. For each file, the object in the bucket changes
first and the file on the disk after it, so a run that stops has changed
nothing that a second run does not find again.

A wipe that began and did not end is pending. The command then refuses
another wipe, and says which one to finish first; and the backup takes
no file from the disk and sends none to the bucket until it is done:
the second run needs the files, and a file that the wipe did not change
yet would go over its object.

A wipe is pending from its first change, and when it found more events
at its end. A first run on a bucket that cannot be listed changes
nothing and leaves nothing pending; a bucket that can be listed and
refuses the first write does. So does a wipe with `--daily-day`: it
notes its days before it reads the first daily file.

The daily job also waits for a pending wipe: its unit fails until the
wipe ended. The timer then writes yesterday in any case, and the six days before
it when they have no file. One of those six that has a file already,
from a `compact --day` on that day, is not written again: run
`compact --day DATE` for it.

If you cannot run a pending wipe again, remove `state/wipe.days` in the
data directory with the units stopped. That gives up what the wipe did
in part:

- the first line of the file names the wipe, and the other lines are
  the days whose daily files can still have its events. Note them: the
  file is the only record. When the packed files are wiped already, a
  later run of the same wipe finds no event and does not go to those
  daily files by itself: give it the days with `--daily-day`;
- for one packed file, the object in the bucket can be wiped while the
  file on the disk is not. The backup then puts the file over the
  object again, if it had not sent that file before. Run the wipe
  again later, for the disk and the bucket, to take the events out.

## After a lost disk

A wipe goes to the daily file of each day where it found an event in
the packed files. After a restore, a daily file can have an event that
no packed file has: the daily job wrote it, and the disk was lost
before the backup sent its packed file. Name the days of such an event
with `--daily-day`, and the wipe searches their daily files with the
same selector:

```console
$ octoflow-rs wipe --id 5f0c... --daily-day 2026-12-03
```

## What a wipe does

- A wiped row keeps its place and its time in the file and loses the
  rest, so the sequences of the other events do not move. A client that
  goes on after a wiped sequence misses nothing.
- The readers see the new file and take the events out of their index.
  No restart is necessary.
- The events leave the daily file of each of their days: the command
  reads that file from the bucket and writes it again without them. It
  does not need the packed files of the day for that. A day with no
  event left has no daily file.
- A feed can show a wiped event for one more minute, from the cache of
  nginx, and for a second minute when nginx asks again before the
  readers saw the change.
- An event that is still in the open log segment is not wiped. The
  command says how many there are and ends with an error. Run it again
  after the segment is packed: five minutes with the default settings,
  longer when the packer has a backlog.
- A selector that new deliveries match all the time, as `--repo` alone
  for a busy repository, finds a new event at each end and stays
  pending. Give it an end: `--to` with a day that is over, or `--id`.
  If the wipe is pending already, stop the deliveries that match (the
  hook in GitHub), wait until the log is packed, and run it again.
- A wipe finds the events that are on the disk. For an event that only
  the bucket still has, older than the retention, restore its days into
  an empty directory and run the wipe on that directory. Restore with no
  `--from` to be sure. To restore less, begin at the day **before**
  the day of the event:
  [`restore --from`](restore-from-the-archive.md) takes the files by
  the day of their first event, and the first events of a day are in a
  file of the day before. That is enough for events that the receiver
  packed with the default settings. A file of an import, or of a
  receiver that packs less often (`OCTOFLOW_ROTATE_SECS`), can begin
  days before its last event. Stop the daily timer and the backup of the host for that
  time (`systemctl stop octoflow-rs-compact.timer octoflow-rs-archive`,
  and wait for a daily run that is in progress): the wipe on the other
  directory does not know of them. The daily job writes the daily
  files too, and the backup can send a file of the host over an object
  that the wipe changed. Start them again after both wipes. And run the same wipe on the host too: the restored directory
  also has events that the host still has on its disk, and a wipe
  changes only the directory that it runs on, and the bucket.
- It does not touch the objects of another prefix, for example the
  files of an archive that was [imported](import-an-archive.md).
