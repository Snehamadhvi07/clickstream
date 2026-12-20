"""Command line: python -m clickstream {produce,process,show,serve}"""

import argparse
import sys
import time

from clickstream import processor, simulate
from clickstream.log import Topic
from clickstream.sink import Sink


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="clickstream")
    sub = p.add_subparsers(dest="cmd", required=True)

    pr = sub.add_parser("produce", help="append simulated events to the log")
    pr.add_argument("--topic", default="data/topic")
    pr.add_argument("--minutes", type=int, default=30)
    pr.add_argument("--users", type=int, default=300)
    pr.add_argument("--seed", type=int, default=1)
    pr.add_argument("--speed", type=float, default=0,
                    help="replay in real time at this speed-up (e.g. 60 = one minute per second); 0 = as fast as possible")

    pc = sub.add_parser("process", help="consume the log and maintain window metrics")
    pc.add_argument("--topic", default="data/topic")
    pc.add_argument("--db", default="data/metrics.db")
    pc.add_argument("--follow", action="store_true", help="keep running and wait for new events")
    pc.add_argument("--lateness", type=int, default=120)

    sh = sub.add_parser("show", help="print the latest windows")
    sh.add_argument("--db", default="data/metrics.db")
    sh.add_argument("--limit", type=int, default=15)

    sv = sub.add_parser("serve", help="HTTP API + dashboard")
    sv.add_argument("--db", default="data/metrics.db")
    sv.add_argument("--port", type=int, default=8000)

    a = p.parse_args(argv)

    if a.cmd == "produce":
        topic = Topic(a.topic)
        evs = simulate.events(a.minutes, a.users, seed=a.seed)
        t0, first = time.time(), evs[0]["arrive"] if evs else 0
        for e in evs:
            if a.speed:
                wait = (e["arrive"] - first) / a.speed - (time.time() - t0)
                if wait > 0:
                    topic.flush()
                    time.sleep(wait)
            topic.append(e["user_id"], {k: v for k, v in e.items() if k != "arrive"})
        topic.close()
        print(f"appended {len(evs)} events to {a.topic} "
              f"(end offsets {[topic.end_offset(p) for p in range(topic.partitions)]})")
        return 0

    if a.cmd == "process":
        sink = Sink(a.db)
        try:
            s = processor.run(Topic(a.topic), sink, follow=a.follow, lateness=a.lateness)
        except KeyboardInterrupt:
            return 0
        summ = sink.summary()
        print(f"processed {s.records} records in {s.commits} commits, finalized {s.finalized} windows")
        print(f"late events: {summ['late_events']}, duplicates dropped: {summ['duplicates_dropped']}")
        return 0

    if a.cmd == "show":
        rows = Sink(a.db).windows(a.limit)
        print(f"{'minute':>8} {'final':>5} {'events':>6} {'users':>5} {'views':>5} {'carts':>5} {'buys':>4} "
              f"{'revenue':>8}  funnel")
        for r in reversed(rows):
            minute = time.strftime("%H:%M", time.gmtime(r["window_start"]))
            print(f"{minute:>8} {'yes' if r['final'] else 'early':>5} {r['events']:>6} {r['active_users']:>5} "
                  f"{r['page_views']:>5} {r['add_to_carts']:>5} {r['purchases']:>4} {r['revenue']:>8.2f}  "
                  f"{r['funnel_viewed']} -> {r['funnel_carted']} -> {r['funnel_purchased']}")
        return 0

    if a.cmd == "serve":
        import uvicorn

        from clickstream.api import create_app
        uvicorn.run(create_app(a.db), port=a.port)
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
