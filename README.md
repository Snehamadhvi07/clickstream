# clickstream — event-time stream processing on a hand-built log (Python)

Real-time shop analytics (active users, revenue and a view → cart → purchase funnel per minute) computed from
a stream of click events. Instead of using Kafka and Flink as black boxes, the two hard parts are built from
scratch so they can be explained:

- **A partitioned, append-only log** with offsets, segment files, checksums and crash recovery (the core of Kafka).
- **A stream processor** with event-time windows, watermarks, de-duplication and exactly-once results across
  crashes (the core of Flink / Spark Structured Streaming).

![dashboard](docs/dashboard.png)

```
 producer (simulated shop traffic: out of order, late, duplicated)
      │ append(key = user_id)
      ▼
 ┌──────────────── log (files) ────────────────┐
 │ p0: [0][1][2][3]...   segment files          │   one writer, many readers
 │ p1: [0][1][2]...      crc32 per record       │   per-user order preserved
 │ p2: ...               torn tail truncated    │
 └──────────────────────────────────────────────┘
      │ read from checkpointed offsets
      ▼
 processor: 1-minute tumbling windows by event time, watermark = slowest partition − 2 min
      │ one SQLite transaction per batch:
      ▼   window results + late events + (offsets, window state)
 results DB ──▶ FastAPI /api/windows, /api/summary, dashboard
```

## Demo

`make demo` produces 30 minutes of traffic and processes it:

```
appended 2342 events to data/topic (end offsets [560, 608, 561, 613])
processed 2342 records in 2 commits, finalized 27 windows
late events: 19, duplicates dropped: 45

  minute final events users views carts buys  revenue  funnel
   08:25   yes    112    61   102     6    4   152.00  56 -> 4 -> 1
   08:26   yes    133    74   123     8    2    24.00  70 -> 6 -> 0
   08:27 early    126    70   109    15    2   130.00  62 -> 9 -> 0
   08:28 early    137    72   125     7    5   182.00  66 -> 6 -> 0
```

`make live` replays an hour of traffic at 60× speed while the processor follows the log; open
<http://localhost:8000> and watch amber (early) windows turn blue (final) as the watermark passes them.

## Design decisions (interview notes)

**Event time, not processing time.** A purchase made at 08:29:58 that reaches the server at 08:30:03 belongs to
the 08:29 window. Windows are keyed by the event's own timestamp, so results do not depend on network delays
or on how fast the processor happens to run.

**Watermarks decide when a window is final.** Because events arrive out of order, a window cannot be closed the
moment its minute ends. The watermark trails the newest event time by an allowed lateness (2 minutes); a window
is final once the watermark passes its end. Before that, its numbers are published as *early* results
(`final = 0`) that may still change — the same trade-off as Flink triggers: fresh numbers now, exact numbers
a little later.

**The watermark is the minimum across partitions.** If one partition is ahead, using its clock would close
windows that a slower partition still has events for. `test_slow_partition_holds_back_the_watermark`.
(The flip side, worth mentioning in an interview: an idle partition holds the watermark back forever; real
systems add an idle timeout.)

**Late events are reported, not silently dropped or silently applied.** An event for an already-final window
goes to `late_events` with its log position and the watermark at the time. Changing a published number without
telling anyone is worse than a known, counted discrepancy.

**De-duplication with bounded memory.** Each open window remembers the event ids it has seen; client retries
with the same id are dropped. When a window closes its ids are discarded — any copy arriving later is late
anyway — so memory is bounded by the watermark, not by the length of the stream.

**Exactly-once results on top of at-least-once delivery.** After a crash, records since the last commit are
read again. That is safe because the checkpoint stores the log offsets **and** the window state that produced
the committed results, written in the **same transaction** as the results. On restart the processor resumes
from exactly the state that matches the output. Late events are keyed by `(partition, offset)`, so a replay
cannot record one twice. `test_crash_and_restart_gives_the_same_results` kills the processor at four points in
the stream and compares every output row with an uninterrupted run.

**The log: offsets are positions, records are checksummed.** Each partition is a directory of segment files
named by their first offset. A record is one line, `<crc32> <json>\n`. Reading from an offset finds the right
segment and scans forward. On startup the writer truncates any torn tail left by a crash mid-write, and readers
stop at the first line that is incomplete or fails its checksum, so nobody ever sees half a record.
`test_torn_write_is_truncated_on_recovery`.

**Keys choose partitions**, so all of one user's events land in one partition, in order. Ordering is only
guaranteed per partition, which is why the processor must not assume global order.

**Distinct counts do not add up.** Active users per minute cannot be summed into active users per hour (the
same person is active in many minutes). The API exposes distinct counts per window only; an hourly number would
need its own window or a mergeable sketch like HyperLogLog.

## Run it

Python 3.11+. The log, windowing and processor use only the standard library; the API uses FastAPI.

```bash
pip install -r requirements.txt
make test     # 19 tests
make demo     # produce, process, print windows
make live     # real-time replay + dashboard on :8000

python -m clickstream produce --minutes 60 --users 500
python -m clickstream process --follow       # keeps running, picks up new events
python -m clickstream serve --port 8000
```

## Project layout

```
clickstream/log.py        partitioned append-only log: segments, offsets, crc, recovery
clickstream/windows.py    event-time windows, watermark, de-duplication, funnel (pure logic)
clickstream/processor.py  read → aggregate → commit results + checkpoint atomically
clickstream/sink.py       SQLite results store and checkpoint
clickstream/simulate.py   realistic traffic: sessions, funnel, delays, retries
clickstream/api.py        FastAPI endpoints + dashboard
tests/                    log, windowing and end-to-end (crash/restart) tests
```

## What I would add next

- Run several processors as a consumer group, each owning a subset of partitions, with rebalancing.
- Log retention (delete old segments) and a sparse offset index per segment for faster seeks.
- Sliding and session windows; HyperLogLog for distinct users over longer periods.
- Swap the file log for Kafka or Redpanda and compare: the processor only needs `read(partition, offset)`.
