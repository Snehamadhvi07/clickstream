"""Event-time tumbling windows with a watermark. Pure logic, no I/O.

Events are grouped by when they *happened* (event time), not when they arrived.
Because events arrive out of order, a window cannot be finished the moment its
minute is over. The watermark says "I believe no more events older than this will
arrive": it trails the newest event time by `lateness` seconds. A window is final
once the watermark passes its end. Events for an already-final window are late:
they are reported separately instead of silently changing a published number.
"""

from dataclasses import dataclass, field


@dataclass
class Window:
    start: int
    events: int = 0
    page_views: int = 0
    add_to_carts: int = 0
    purchases: int = 0
    revenue: float = 0.0
    users: set = field(default_factory=set)
    viewed: set = field(default_factory=set)     # sessions with a page_view
    carted: set = field(default_factory=set)     # sessions with an add_to_cart
    purchased: set = field(default_factory=set)  # sessions with a purchase
    seen_ids: set = field(default_factory=set)   # for de-duplication

    def add(self, e: dict) -> None:
        self.events += 1
        self.users.add(e["user_id"])
        kind = e["type"]
        if kind == "page_view":
            self.page_views += 1
            self.viewed.add(e["session_id"])
        elif kind == "add_to_cart":
            self.add_to_carts += 1
            self.carted.add(e["session_id"])
        elif kind == "purchase":
            self.purchases += 1
            self.revenue += e.get("amount", 0.0)
            self.purchased.add(e["session_id"])

    def metrics(self, size: int) -> dict:
        # Funnel steps only count sessions that also did every earlier step in this window.
        viewed_carted = self.viewed & self.carted
        return {
            "window_start": self.start,
            "window_end": self.start + size,
            "events": self.events,
            "active_users": len(self.users),
            "page_views": self.page_views,
            "add_to_carts": self.add_to_carts,
            "purchases": self.purchases,
            "revenue": round(self.revenue, 2),
            "funnel_viewed": len(self.viewed),
            "funnel_carted": len(viewed_carted),
            "funnel_purchased": len(viewed_carted & self.purchased),
        }

    def to_state(self) -> dict:
        d = {k: v for k, v in self.__dict__.items()}
        for k in ("users", "viewed", "carted", "purchased", "seen_ids"):
            d[k] = sorted(d[k])
        return d

    @classmethod
    def from_state(cls, d: dict) -> "Window":
        w = cls(**d)
        for k in ("users", "viewed", "carted", "purchased", "seen_ids"):
            setattr(w, k, set(getattr(w, k)))
        return w


class Aggregator:
    def __init__(self, partitions: int, size: int = 60, lateness: int = 120):
        self.partitions = partitions
        self.size = size
        self.lateness = lateness
        self.windows: dict[int, Window] = {}
        self.max_ts: dict[int, int] = {}  # newest event time seen per partition
        self.closed_before = 0             # every window starting before this is final
        self.duplicates = 0
        self.late = 0

    def watermark(self) -> int | None:
        """min over partitions of (newest event time - lateness).

        Taking the minimum means one partition that is ahead cannot close windows
        that a slower partition still has events for.
        """
        if not self.max_ts:
            return None
        return min(self.max_ts.values()) - self.lateness

    def add(self, partition: int, e: dict) -> str:
        """Feed one event. Returns 'ok', 'duplicate' or 'late'."""
        ts = int(e["ts"])
        self.max_ts[partition] = max(self.max_ts.get(partition, ts), ts)
        start = ts - ts % self.size
        if start < self.closed_before:
            self.late += 1
            return "late"
        w = self.windows.get(start)
        if w is None:
            w = self.windows[start] = Window(start)
        if e["event_id"] in w.seen_ids:
            self.duplicates += 1
            return "duplicate"
        w.seen_ids.add(e["event_id"])
        w.add(e)
        return "ok"

    def advance(self) -> list[Window]:
        """Close and return every window whose end is at or before the watermark.

        Once a window is closed its de-duplication ids are dropped too: any event
        for it from now on is late anyway, so memory stays bounded by the watermark.
        """
        wm = self.watermark()
        if wm is None:
            return []
        self.closed_before = max(self.closed_before, wm - wm % self.size)
        done = [self.windows.pop(s) for s in sorted(self.windows) if s < self.closed_before]
        return done

    def open_windows(self) -> list[Window]:
        return [self.windows[s] for s in sorted(self.windows)]

    def to_state(self) -> dict:
        return {
            "windows": [w.to_state() for w in self.open_windows()],
            "max_ts": {str(p): t for p, t in self.max_ts.items()},
            "closed_before": self.closed_before,
            "duplicates": self.duplicates,
            "late": self.late,
        }

    @classmethod
    def from_state(cls, d: dict, partitions: int, size: int = 60, lateness: int = 120) -> "Aggregator":
        a = cls(partitions, size, lateness)
        a.windows = {w["start"]: Window.from_state(w) for w in d["windows"]}
        a.max_ts = {int(p): t for p, t in d["max_ts"].items()}
        a.closed_before = d["closed_before"]
        a.duplicates = d["duplicates"]
        a.late = d["late"]
        return a
