"""Results store (SQLite). Window results, late events and the processor checkpoint
are written in one transaction, which is what makes restarts exact."""

import json
import sqlite3
import time
from pathlib import Path

DDL = """
CREATE TABLE IF NOT EXISTS window_metrics (
    window_start     INTEGER PRIMARY KEY,
    window_end       INTEGER NOT NULL,
    final            INTEGER NOT NULL,   -- 0 = early result, may still change; 1 = watermark passed
    events           INTEGER NOT NULL,
    active_users     INTEGER NOT NULL,
    page_views       INTEGER NOT NULL,
    add_to_carts     INTEGER NOT NULL,
    purchases        INTEGER NOT NULL,
    revenue          REAL NOT NULL,
    funnel_viewed    INTEGER NOT NULL,
    funnel_carted    INTEGER NOT NULL,
    funnel_purchased INTEGER NOT NULL,
    updated_at       REAL NOT NULL
);

-- Events that arrived after their window was final. Keyed by log position, so a replay
-- after a crash cannot record the same late event twice.
CREATE TABLE IF NOT EXISTS late_events (
    partition  INTEGER NOT NULL,
    log_offset INTEGER NOT NULL,
    event_id   TEXT NOT NULL,
    event_ts   INTEGER NOT NULL,
    watermark  INTEGER NOT NULL,
    PRIMARY KEY (partition, log_offset)
);

-- Where the processor is in the log, plus its in-memory state, as of the last commit.
CREATE TABLE IF NOT EXISTS checkpoint (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    offsets    TEXT NOT NULL,
    state      TEXT NOT NULL,
    updated_at REAL NOT NULL
);
"""

METRIC_COLS = ["window_start", "window_end", "events", "active_users", "page_views", "add_to_carts",
               "purchases", "revenue", "funnel_viewed", "funnel_carted", "funnel_purchased"]


class Sink:
    def __init__(self, path: str):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode = WAL")
        self.conn.executescript(DDL)

    def load_checkpoint(self) -> tuple[dict[int, int], dict] | None:
        row = self.conn.execute("SELECT offsets, state FROM checkpoint WHERE id = 1").fetchone()
        if row is None:
            return None
        return {int(p): o for p, o in json.loads(row["offsets"]).items()}, json.loads(row["state"])

    def commit(self, final: list[dict], early: list[dict], late: list[tuple],
               offsets: dict[int, int], state: dict) -> None:
        now = time.time()
        cols = METRIC_COLS + ["final", "updated_at"]
        upsert = (
            f"INSERT INTO window_metrics ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))}) "
            f"ON CONFLICT (window_start) DO UPDATE SET "
            + ", ".join(f"{c} = excluded.{c}" for c in cols[1:])
        )
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.executemany(upsert, [[m[c] for c in METRIC_COLS] + [1, now] for m in final])
            # An early result must never overwrite a final one.
            self.conn.executemany(upsert + " WHERE window_metrics.final = 0",
                                  [[m[c] for c in METRIC_COLS] + [0, now] for m in early])
            self.conn.executemany("INSERT OR IGNORE INTO late_events VALUES (?, ?, ?, ?, ?)", late)
            self.conn.execute(
                "INSERT OR REPLACE INTO checkpoint VALUES (1, ?, ?, ?)",
                (json.dumps({str(p): o for p, o in offsets.items()}), json.dumps(state), now),
            )
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise

    def windows(self, limit: int = 30) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM window_metrics ORDER BY window_start DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def summary(self) -> dict:
        row = self.conn.execute(
            """SELECT COUNT(*) AS windows, COALESCE(SUM(events), 0) AS events,
                      COALESCE(SUM(purchases), 0) AS purchases, ROUND(COALESCE(SUM(revenue), 0), 2) AS revenue
               FROM window_metrics WHERE final = 1""").fetchone()
        late = self.conn.execute("SELECT COUNT(*) FROM late_events").fetchone()[0]
        cp = self.load_checkpoint()
        state = cp[1] if cp else {}
        return {**dict(row), "late_events": late, "duplicates_dropped": state.get("duplicates", 0),
                "offsets": cp[0] if cp else {}}

    def close(self) -> None:
        self.conn.close()
