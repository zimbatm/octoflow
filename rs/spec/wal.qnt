// The write side: append, sync, rotate, pack, remove, and two kinds of
// stop. It models rs/src/wal.rs (Writer::open, append, rotate) and
// rs/src/pack.rs (pack_segment).
//
//   quint run wal.qnt --invariant=safe --max-steps=40 --max-samples=20000
module wal {
  type Entry = { seq: int, ev: int, seg: int }
  type File = { first: int, last: int, recs: Set[{ seq: int, ev: int }] }

  // sequences that a start skips when the last stop was not clean.
  // 0 is the code before the fix; the invariant noReuse then fails.
  pure val JUMP = 3
  // the most records that the kernel holds back: the receiver does not
  // sync, so this is what the page cache has not written yet
  pure val MAX_UNSYNCED = 3

  var wal: Set[Entry]        // what the files of the log hold, as a process reads them
  var synced: Set[Entry]     // the part that a power loss keeps
  var closed: Set[int]     // segments that are complete, by their first sequence
  var cur: int             // the open segment
  var files: Set[File]     // packed files; durable from the moment they exist
  var nextSeq: int
  var nextEv: int
  var acked: Set[{ seq: int, ev: int }]  // deliveries that got a 200
  var seen: Set[{ seq: int, ev: int }]   // what a client was sent
  var powerLosses: int

  pure def maxOf(s: Set[int], floor: int): int = s.fold(floor, (a, b) => if (b > a) b else a)

  val packedLast = maxOf(files.map(f => f.last), 0)
  val stored = wal.map(r => { seq: r.seq, ev: r.ev }).union(files.map(f => f.recs).flatten())

  action init = all {
    wal' = Set(), synced' = Set(), closed' = Set(), cur' = 1, files' = Set(),
    nextSeq' = 1, nextEv' = 1, acked' = Set(), seen' = Set(), powerLosses' = 0,
  }

  action receive = all {
    wal.filter(r => not(synced.contains(r))).size() < MAX_UNSYNCED,
    wal' = wal.union(Set({ seq: nextSeq, ev: nextEv, seg: cur })),
    acked' = acked.union(Set({ seq: nextSeq, ev: nextEv })),
    nextSeq' = nextSeq + 1, nextEv' = nextEv + 1,
    synced' = synced, closed' = closed, cur' = cur, files' = files, seen' = seen,
    powerLosses' = powerLosses,
  }

  // the kernel writes the log to the disk, some seconds after the append
  action syncLog = all {
    synced' = wal,
    wal' = wal, closed' = closed, cur' = cur, files' = files, nextSeq' = nextSeq,
    nextEv' = nextEv, acked' = acked, seen' = seen, powerLosses' = powerLosses,
  }

  // rotate() opens the next segment; it does not sync the one it closes
  action rotate = all {
    wal.exists(r => r.seg == cur),
    synced' = synced, closed' = closed.union(Set(cur)), cur' = nextSeq,
    wal' = wal, files' = files, nextSeq' = nextSeq, nextEv' = nextEv, acked' = acked,
    seen' = seen, powerLosses' = powerLosses,
  }

  // pack_segment, first half: the file is written, synced and renamed
  action packWrite = {
    nondet s = oneOf(closed)
    val recs = wal.filter(r => r.seg == s)
    all {
      not(files.exists(f => f.first == s)),
      recs.size() > 0,
      files' = files.union(Set({
        first: s, last: maxOf(recs.map(r => r.seq), 0),
        recs: recs.map(r => { seq: r.seq, ev: r.ev }),
      })),
      wal' = wal, synced' = synced, closed' = closed, cur' = cur, nextSeq' = nextSeq,
      nextEv' = nextEv, acked' = acked, seen' = seen, powerLosses' = powerLosses,
    }
  }

  // pack_segment, second half: the segment goes
  action packRemove = {
    nondet s = oneOf(closed)
    all {
      files.exists(f => f.first == s),
      wal' = wal.filter(r => r.seg != s),
      synced' = synced.filter(r => r.seg != s),
      closed' = closed.exclude(Set(s)),
      cur' = cur, files' = files, nextSeq' = nextSeq, nextEv' = nextEv, acked' = acked,
      seen' = seen, powerLosses' = powerLosses,
    }
  }

  // the read side sends a client any record that it can read
  action observe = {
    nondet r = oneOf(stored)
    all {
      seen' = seen.union(Set(r)),
      wal' = wal, synced' = synced, closed' = closed, cur' = cur, files' = files,
      nextSeq' = nextSeq, nextEv' = nextEv, acked' = acked, powerLosses' = powerLosses,
    }
  }

  // Writer::open over what the disk holds. A segment goes only when the
  // file of that segment exists. The name of the open segment is on
  // disk too, so the sequence never starts below it. `clean` is false
  // when records may be lost.
  action recover(disk: Set[Entry], clean: bool): bool = {
    val kept = disk.filter(r => not(files.exists(f => f.first == r.seg)))
    val reached = maxOf(Set(maxOf(kept.map(r => r.seq), packedLast) + 1, cur), 1)
    val resume = reached + (if (clean) 0 else JUMP)
    all {
      wal' = kept, synced' = kept,
      closed' = kept.map(r => r.seg),
      cur' = resume, nextSeq' = resume,
      files' = files, nextEv' = nextEv, acked' = acked, seen' = seen,
    }
  }

  // kill -9: the page cache survives, so the files keep every record,
  // but the start cannot tell that from a power loss
  action kill = all { recover(wal, false), powerLosses' = powerLosses }

  // SIGTERM: close() syncs and leaves the marker
  action cleanStop = all { recover(wal, true), powerLosses' = powerLosses }

  action powerLoss = all { recover(synced, false), powerLosses' = powerLosses + 1 }

  action step = any { receive, syncLog, rotate, packWrite, packRemove, observe, kill, cleanStop, powerLoss }

  // without a power loss, no acknowledged delivery is lost
  val durable = powerLosses > 0 or acked.subseteq(stored)
  // a power loss loses at most the records since the last sync
  val boundedLoss = acked.exclude(stored).size() <= MAX_UNSYNCED * powerLosses
  // the disk never holds two events under one sequence
  val unique = stored.forall(a => stored.forall(b => a.seq != b.seq or a.ev == b.ev))
  // a sequence that a client saw never names another event later
  val noReuse = seen.forall(a => stored.forall(b => a.seq != b.seq or a.ev == b.ev))

  val safe = durable and boundedLoss and unique and noReuse
}
