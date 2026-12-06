// The read side for one client: the index, the broadcast channel, and
// the loop of rs/src/sse.rs that reads the history and then the live
// events. It models Store::push and Store::load_parquet (store.rs) and
// the two loops of `stream` (sse.rs).
//
//   quint run handover.qnt --invariant=safe --max-steps=60 --max-samples=50000
module handover {
  type Msg = { resync: bool, seq: int }

  pure val CHUNK = 2      // matches that one read of the index returns
  pure val CAPACITY = 2   // messages that the channel keeps for a slow client
  pure val MAX_SEQ = 8
  // the route of the client: here every sequence that is not a multiple of 3
  pure def wanted(s: int): bool = s % 3 != 0

  var index: List[int]        // the sequences in the index, rising
  var toSend: List[Msg]       // what the tail thread has still to send, in order
  var subscribed: bool
  var queue: List[Msg]        // the channel as this client sees it
  var lagged: bool            // the channel dropped messages of this client
  var cursor: int             // the last sequence that the client is past
  var out: List[int]          // what the client was sent
  var phase: str              // "top", "history", "live"

  val newest = if (index.length() == 0) 0 else index[index.length() - 1]
  pure def later(a: int, b: int): int = if (a > b) a else b

  action init = all {
    index' = [], toSend' = [], subscribed' = false, queue' = [], lagged' = false,
    cursor' = 0, out' = [], phase' = "top",
  }

  // Store::push, first half: the event enters the index under the lock
  action tailIndex = all {
    newest < MAX_SEQ,
    index' = index.append(newest + 1),
    toSend' = toSend.append({ resync: false, seq: newest + 1 }),
    subscribed' = subscribed, queue' = queue, lagged' = lagged, cursor' = cursor,
    out' = out, phase' = phase,
  }

  // Store::load_parquet: events enter the index without a message each;
  // one Resync follows. The tail thread does both, so the order holds.
  action loadFile = all {
    newest + 2 <= MAX_SEQ,
    index' = index.append(newest + 1).append(newest + 2),
    toSend' = toSend.append({ resync: true, seq: 0 }),
    subscribed' = subscribed, queue' = queue, lagged' = lagged, cursor' = cursor,
    out' = out, phase' = phase,
  }

  // broadcast::Sender::send. A full channel drops its oldest message,
  // and the receiver learns of it at its next recv.
  action send = all {
    toSend.length() > 0,
    toSend' = toSend.tail(),
    if (not(subscribed)) all { queue' = queue, lagged' = lagged }
    else if (queue.length() < CAPACITY) all { queue' = queue.append(toSend.head()), lagged' = lagged }
    else all { queue' = queue.tail().append(toSend.head()), lagged' = true },
    index' = index, subscribed' = subscribed, cursor' = cursor, out' = out, phase' = phase,
  }

  // the top of the outer loop: subscribe before the look at the index
  action subscribe = all {
    phase == "top",
    subscribed' = true, queue' = [], lagged' = false, phase' = "history",
    index' = index, toSend' = toSend, cursor' = cursor, out' = out,
  }

  // one next_matches and its fetch
  action readHistory = {
    val found = index.select(s => s > cursor and wanted(s))
    val chunk = found.slice(0, if (found.length() < CHUNK) found.length() else CHUNK)
    val reached = if (chunk.length() == CHUNK) chunk[CHUNK - 1] else later(newest, cursor)
    all {
      phase == "history",
      out' = out.concat(chunk),
      cursor' = reached,
      phase' = if (chunk.length() == 0) "live" else "history",
      index' = index, toSend' = toSend, subscribed' = subscribed, queue' = queue, lagged' = lagged,
    }
  }

  // one recv of the live loop
  action recv = all {
    phase == "live",
    if (lagged) all {
      // Err(Lagged): back to the top, which reads the index again
      phase' = "top", lagged' = false, subscribed' = false, queue' = [],
      cursor' = cursor, out' = out,
    } else all {
      queue.length() > 0,
      queue' = queue.tail(), lagged' = lagged,
      if (queue.head().resync) all {
        phase' = "top", subscribed' = false, cursor' = cursor, out' = out,
      } else if (queue.head().seq <= cursor) all {
        phase' = phase, subscribed' = subscribed, cursor' = cursor, out' = out,
      } else all {
        phase' = phase, subscribed' = subscribed,
        cursor' = queue.head().seq,
        out' = if (wanted(queue.head().seq)) out.append(queue.head().seq) else out,
      },
    },
    index' = index, toSend' = toSend,
  }

  action step = any { tailIndex, loadFile, send, subscribe, readHistory, recv }

  // the client got every wanted event up to its cursor, once, in order
  val complete = out == index.select(s => s <= cursor and wanted(s))
  // the cursor never passes the index
  val bounded = cursor <= newest
  val safe = complete and bounded
}
