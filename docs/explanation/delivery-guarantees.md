# Delivery guarantees

What Octoflow promises about an event, and where it can be lost,
repeated or late.

## From GitHub to the disk

GitHub sends a delivery once. It does not send a refused or a lost
delivery again by itself. So the receiver answers 200 only after the
delivery is in its log (or was there already, or is a ping, which it
does not store), and everything in front of the receiver is made
to refuse nothing.

| Situation | Result |
|---|---|
| The receiver starts again: a deploy, a crash | nothing is lost. systemd holds the port, and the delivery waits |
| The receiver process is killed | nothing that got a 200 is lost |
| The host loses power | the deliveries that the kernel had not written yet are lost: some seconds. The receiver does not sync each delivery |
| The host is down | every delivery of that time is lost |
| The disk is full | the receiver answers 503 (`store_error`), and the delivery is lost |
| The sender ends its request early | the delivery never reaches the receiver. nginx logs a 499, a 400 or a 408 |
| A record of a segment is damaged on the disk | that record and those after it in the segment are not served and not packed; the packer keeps the segment as `*.damaged`, and goes on with the next one |

A person with admin rights on the webhook can send a lost delivery
again from the settings page of the hook. Octoflow takes it as any
other delivery.

## Once, or more than once

- A delivery id is stored once. GitHub sometimes sends a delivery
  twice; the second one gets a 200 and is not stored. The receiver
  knows the last 600,000 to 1,200,000 ids.
- One sequence is one event, for all time. See
  [the sequence](architecture.md#the-sequence).

## From the disk to a client

A stream gives every event of its route once and in order, from where
the client began:

- A client that comes back with `Last-Event-ID` goes on after that
  event, on either reader, as far back as the files on the disk go.
- A client that is slower than the events is not dropped and gets no
  hole: it reads from the files until it has caught up.
- When a reader stops, its streams end. The client connects again and
  goes on.
- An id outside the range of sequences of the directory, as most ids
  of another server are, starts at the live end, and the `connected` event says
  `"reset": true`.

A feed is one answer and not a stream: a feed reader that asks too
seldom for a busy route misses entries. Use a stream to miss nothing.

## From the disk to the bucket

- A packed file leaves the disk only after it is in the bucket.
- The backup sends a packed file when it is written, so it is usually
  one file behind: 5 minutes. Events that are still in the open segment
  are only on the disk. When the bucket does not answer, the backup
  falls behind for that time, and the files wait on the disk:
  `octoflow_archive_files_waiting` counts them.
- A host that lost its disk gets the packed files back with
  [`restore`](../how-to/restore-from-the-archive.md), and loses the
  events since the last file that the backup had sent.

## Time

`received_at` is when the receiver took the delivery, not when the
event happened on GitHub. GitHub sends most events within a second, and
can be minutes late. The daily file of a day has the events that were
received on that UTC day.

## A wipe

[`wipe`](../how-to/wipe-events.md) removes the content of selected
events from the disk, the bucket and the daily files. A client that
already has an event keeps it: a stream and a feed cannot take an event
back.
