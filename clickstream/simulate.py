"""Simulated shop traffic, delivered the way real networks deliver it.

Users browse in sessions (page views, sometimes add to cart, sometimes buy). Each event
gets an arrival delay: most arrive within seconds, ~3% are a minute or two behind (the
watermark absorbs these), ~1% are minutes behind (they arrive after their window is
final), and ~2% are delivered twice (client retries).
"""

import random
import uuid

PRODUCTS = [("headphones", 79.0), ("keyboard", 49.0), ("mug", 12.0), ("backpack", 65.0), ("lamp", 30.0)]


def events(minutes: int = 30, users: int = 300, start_ts: int = 1_704_096_000, seed: int = 1) -> list[dict]:
    """Return events in *arrival* order (what a producer would send), each with an `arrive` time."""
    rng = random.Random(seed)
    uid = lambda: str(uuid.UUID(int=rng.getrandbits(128)))
    end = start_ts + minutes * 60
    out = []
    for u in range(users):
        user = f"user-{u:04d}"
        t = start_ts + rng.randrange(minutes * 60)
        while t < end:
            session = uid()
            for _ in range(rng.randint(1, 6)):
                out.append(_event(uid(), user, session, "page_view", t))
                t += rng.randint(5, 40)
            if rng.random() < 0.35:
                out.append(_event(uid(), user, session, "add_to_cart", t))
                t += rng.randint(10, 60)
                if rng.random() < 0.45:
                    _, price = rng.choice(PRODUCTS)
                    out.append(_event(uid(), user, session, "purchase", t, amount=price))
            t += rng.randint(120, 900)  # gap before the next session

    delivered = []
    for e in out:
        r = rng.random()
        if r < 0.01:
            delay = rng.randint(200, 400)   # beyond the watermark: will be late
        elif r < 0.04:
            delay = rng.randint(30, 100)    # out of order, but within allowed lateness
        else:
            delay = rng.uniform(0, 3)
        delivered.append({**e, "arrive": e["ts"] + delay})
        if rng.random() < 0.02:
            delivered.append({**e, "arrive": e["ts"] + delay + rng.uniform(0.5, 5)})  # client retry
    delivered = [e for e in delivered if e["ts"] < end]
    delivered.sort(key=lambda e: e["arrive"])
    return delivered


def _event(event_id, user, session, kind, ts, amount=None):
    e = {"event_id": event_id, "user_id": user, "session_id": session, "type": kind, "ts": ts}
    if amount is not None:
        e["amount"] = amount
    return e
