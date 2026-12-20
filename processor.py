"""Reads the log, maintains windows, and commits results + position atomically.

Delivery is at-least-once (after a crash, records since the last commit are read again),
but results are exactly-once: the checkpoint holds the log offsets *and* the window state
that produced the committed results, all written in one transaction. Restarting from it
replays exactly the records that were not yet reflected in the output.
"""

import time
from dataclasses import dataclass

from clickstream.log import Topic
from clickstream.sink import Sink
from clickstream.windows import Aggregator


@dataclass
class Stats:
    records: int = 0
    commits: int = 0
    finalized: int = 0


class Crash(Exception):
    """Raised by tests to simulate the process dying between commits."""


def run(topic: Topic, sink: Sink, *, batch: int = 500, follow: bool = False, idle_sleep: float = 0.5,
        size: int = 60, lateness: int = 120, crash_after: int | None = None) -> Stats:
    cp = sink.load_checkpoint()
    if cp:
        offsets, state = cp
        agg = Aggregator.from_state(state, topic.partitions, size, lateness)
    else:
        offsets, agg = {p: 0 for p in range(topic.partitions)}, Aggregator(topic.partitions, size, lateness)

    stats = Stats()
    while True:
        late: list[tuple] = []
        closed = []
        got = 0
        for rec in _interleave(topic, offsets, batch):
            if crash_after is not None and stats.records >= crash_after:
                raise Crash(f"simulated crash after {stats.records} records")
            if agg.add(rec.partition, rec.value) == "late":
                late.append((rec.partition, rec.offset, rec.value["event_id"], int(rec.value["ts"]),
                             agg.watermark()))
            # The watermark moves per event, so what counts as late does not depend on batch size.
            closed += agg.advance()
            offsets[rec.partition] = rec.offset + 1
            stats.records += 1
            got += 1

        if got:
            sink.commit(
                final=[w.metrics(size) for w in closed],
                early=[w.metrics(size) for w in agg.open_windows()],
                late=late,
                offsets=offsets,
                state=agg.to_state(),
            )
            stats.commits += 1
            stats.finalized += len(closed)
            continue
        if not follow:
            return stats
        time.sleep(idle_sleep)


def _interleave(topic: Topic, offsets: dict[int, int], batch: int):
    """Read one batch from every partition and merge them by arrival position.

    Each partition stays in order; across partitions records are taken round-robin,
    roughly as they would arrive from a live log.
    """
    reads = [topic.read(p, offsets[p], batch) for p in range(topic.partitions)]
    for i in range(max((len(r) for r in reads), default=0)):
        for r in reads:
            if i < len(r):
                yield r[i]
