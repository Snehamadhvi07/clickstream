"""A small partitioned, append-only log (the core idea behind Kafka), stored as files.

    topic/
      topic.json                      {"partitions": 4, "segment_records": 5000}
      p0/00000000000000000000.log     records with offsets 0..4999
      p0/00000000000000005000.log     records with offsets 5000..
      p1/...

Each record is one line: `<crc32 hex> <json>\\n`. The offset of a record is its position in
its partition. A record's key picks its partition, so all events for one user stay in order.

One writer per topic; any number of readers. A reader never sees a half-written record:
a line without its trailing newline is treated as not written yet.
"""

import json
import os
import zlib
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Record:
    partition: int
    offset: int
    value: dict


def _encode(value: dict) -> bytes:
    body = json.dumps(value, separators=(",", ":"), sort_keys=True).encode()
    return b"%08x %s\n" % (zlib.crc32(body), body)


def _decode(line: bytes) -> dict | None:
    """Return the record, or None if the line is torn or corrupt."""
    if not line.endswith(b"\n") or len(line) < 10 or line[8:9] != b" ":
        return None
    body = line[9:-1]
    try:
        if int(line[:8], 16) != zlib.crc32(body):
            return None
        return json.loads(body)
    except ValueError:
        return None


def partition_for(key: str, partitions: int) -> int:
    return zlib.crc32(key.encode()) % partitions


class Topic:
    def __init__(self, path: str | Path, partitions: int = 4, segment_records: int = 5000):
        self.path = Path(path)
        meta = self.path / "topic.json"
        if meta.exists():
            cfg = json.loads(meta.read_text())
        else:
            self.path.mkdir(parents=True, exist_ok=True)
            cfg = {"partitions": partitions, "segment_records": segment_records}
            meta.write_text(json.dumps(cfg))
        self.partitions: int = cfg["partitions"]
        self.segment_records: int = cfg["segment_records"]
        for p in range(self.partitions):
            (self.path / f"p{p}").mkdir(exist_ok=True)
        self._writers: dict[int, tuple] = {}  # partition -> (file, next_offset, segment_base)

    # ---- writing -------------------------------------------------------------

    def append(self, key: str, value: dict) -> tuple[int, int]:
        """Append one record and return (partition, offset)."""
        p = partition_for(key, self.partitions)
        f, next_off, base = self._writer(p)
        if next_off - base >= self.segment_records:
            f.close()
            base = next_off
            f = open(self._segment(p, base), "ab")
        f.write(_encode(value))
        self._writers[p] = (f, next_off + 1, base)
        return p, next_off

    def flush(self, fsync: bool = False) -> None:
        for f, _, _ in self._writers.values():
            f.flush()
            if fsync:
                os.fsync(f.fileno())

    def close(self) -> None:
        self.flush()
        for f, _, _ in self._writers.values():
            f.close()
        self._writers.clear()

    def end_offset(self, partition: int) -> int:
        """The offset the next record in this partition will get."""
        if partition in self._writers:
            return self._writers[partition][1]
        segs = self._segments(partition)
        if not segs:
            return 0
        return segs[-1] + sum(1 for _ in self._valid_lines(self._segment(partition, segs[-1])))

    def _writer(self, p: int):
        if p not in self._writers:
            segs = self._segments(p)
            base = segs[-1] if segs else 0
            path = self._segment(p, base)
            count = self._recover(path)
            self._writers[p] = (open(path, "ab"), base + count, base)
        return self._writers[p]

    def _recover(self, path: Path) -> int:
        """Cut off a torn or corrupt tail left by a crash mid-write. Returns the valid record count."""
        if not path.exists():
            return 0
        count = good_bytes = 0
        for line, end in self._valid_lines(path, with_pos=True):
            count, good_bytes = count + 1, end
        if path.stat().st_size != good_bytes:
            with open(path, "r+b") as f:
                f.truncate(good_bytes)
        return count

    # ---- reading -------------------------------------------------------------

    def read(self, partition: int, offset: int, max_records: int = 1000) -> list[Record]:
        """Read up to max_records starting at offset. Returns [] when caught up."""
        out: list[Record] = []
        segs = self._segments(partition)
        start = max((i for i, b in enumerate(segs) if b <= offset), default=None)
        if start is None:
            return out
        for base in segs[start:]:
            pos = base
            for value in self._valid_lines(self._segment(partition, base)):
                if pos >= offset:
                    out.append(Record(partition, pos, value))
                    if len(out) >= max_records:
                        return out
                pos += 1
        return out

    def _valid_lines(self, path: Path, with_pos: bool = False):
        end = 0
        with open(path, "rb") as f:
            for line in f:
                value = _decode(line)
                if value is None:
                    return
                end += len(line)
                yield (value, end) if with_pos else value

    def _segments(self, p: int) -> list[int]:
        return sorted(int(f.stem) for f in (self.path / f"p{p}").glob("*.log"))

    def _segment(self, p: int, base: int) -> Path:
        return self.path / f"p{p}" / f"{base:020d}.log"
