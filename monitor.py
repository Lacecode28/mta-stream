"""Health check: feed freshness, consumer lag and bad events.

  python monitor.py            check once (exit code 1 if anything is wrong)
  python monitor.py --watch    check every 10 seconds
"""
import argparse
import time
from pathlib import Path

import warehouse
from consumer import TOPIC, open_topic


def evaluate(now, newest_feed_ts, lag, total, bad, max_age, max_lag, max_bad_pct):
    """Returns [(ok, message)]. Kept free of I/O so it is easy to test."""
    checks = []

    # Check 1, freshness: how many seconds old is our newest data?
    if newest_feed_ts is None:
        checks.append((False, "freshness: no data in the warehouse yet"))
    else:
        age = now - newest_feed_ts
        checks.append((age <= max_age, f"freshness: newest snapshot is {age}s old (limit {max_age}s)"))

    # Check 2, lag: how many messages are still waiting for the consumer?
    checks.append((lag <= max_lag, f"consumer lag: {lag} messages (limit {max_lag})"))

    # Check 3, bad events: what percentage couldn't be used? (Avoids dividing by zero.)
    pct = 100 * bad / total if total else 0.0
    checks.append((pct <= max_bad_pct,
                   f"bad events: {bad} of {total} read, {pct:.3f}% (limit {max_bad_pct}%)"))
    return checks


def check(args):
    # Get the numbers from the database. Read-only, so the monitor can't change any data.
    with warehouse.open_db(args.db, read_only=True) as con:
        rows, newest = con.execute("SELECT count(*), max(feed_ts) FROM stop_times").fetchone()
        bad = con.execute("SELECT count(*) FROM bad_events WHERE topic = ?", [args.topic]).fetchone()[0]
        saved = warehouse.load_offsets(con, args.topic)
    consumer, first, end = open_topic(args.broker, args.topic)
    consumer.close()
    lag = sum(end[tp] - max(saved.get(tp.partition, 0), first[tp]) for tp in end)
    total = sum(saved.values())

    checks = evaluate(int(time.time()), newest, lag, total, bad,
                      args.max_age, args.max_lag, args.max_bad_pct)
    print(f"{time.strftime('%H:%M:%S')}  {rows} rows in stop_times")
    for ok, message in checks:
        print("  OK   " if ok else "  ALERT", message)
    return all(ok for ok, _ in checks)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--broker", default="localhost:19092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--db", default="warehouse.duckdb")
    ap.add_argument("--max-age", type=int, default=120, help="seconds")
    ap.add_argument("--max-lag", type=int, default=10000, help="messages")
    ap.add_argument("--max-bad-pct", type=float, default=1.0)
    ap.add_argument("--watch", action="store_true")
    args = ap.parse_args()

    if not Path(args.db).exists():
        raise SystemExit(f"{args.db} not found. Run consumer.py first.")
    try:
        while True:
            healthy = check(args)
            if not args.watch:
                raise SystemExit(0 if healthy else 1)
            time.sleep(10)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
