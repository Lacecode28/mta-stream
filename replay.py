"""Reprocess events from the broker without creating duplicates.

  python replay.py                         re-apply everything to the live warehouse
  python replay.py --since-minutes 30      re-apply only recent messages
  python replay.py --into rebuilt.duckdb   build a second warehouse and compare

Stop consumer.py first. The live read position is not changed.
"""
import argparse
import time
from collections import Counter
from pathlib import Path

import warehouse
from consumer import TOPIC, open_topic


def replay(broker, topic, db, since_minutes=None, stop_at=None):
    """Apply messages up to stop_at ({partition: offset}), or the current end."""
    warehouse.init_db(db)
    consumer, first, end = open_topic(broker, topic)
    if stop_at is not None:
        end = {tp: min(end[tp], stop_at.get(tp.partition, first[tp])) for tp in end}
    start = dict(first)
    if since_minutes is not None:
        cutoff = int((time.time() - since_minutes * 60) * 1000)
        found = consumer.offsets_for_times({tp: cutoff for tp in first})
        start = {tp: found[tp].offset if found.get(tp) else end[tp] for tp in first}

    totals = Counter()
    try:
        for tp in start:
            consumer.seek(tp, start[tp])
        while any(consumer.position(tp) < end[tp] for tp in end):
            polled = consumer.poll(timeout_ms=1000)
            records = [r for tp, recs in polled.items() for r in recs if r.offset < end[tp]]
            if records:
                with warehouse.open_db(db) as con:
                    totals.update(warehouse.apply_batch(con, records, save_offsets=False))
    finally:
        consumer.close()
    return totals


def read_fingerprint(db):
    with warehouse.open_db(db, read_only=True) as con:
        return warehouse.fingerprint(con)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--broker", default="localhost:19092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--db", default="warehouse.duckdb")
    ap.add_argument("--since-minutes", type=float)
    ap.add_argument("--into", help="new database file to build and compare with --db")
    args = ap.parse_args()

    if not Path(args.db).exists():
        raise SystemExit(f"{args.db} not found. Run consumer.py first.")
    if args.into and Path(args.into).exists():
        raise SystemExit(f"{args.into} already exists. Pick a new name or delete it.")
    if args.into and args.since_minutes is not None:
        raise SystemExit("--into compares full history, so don't combine it with --since-minutes.")

    # Only replay what the live warehouse has already read, so that before and after
    # are comparable even if the producer is still running.
    with warehouse.open_db(args.db, read_only=True) as con:
        stop_at = warehouse.load_offsets(con, args.topic)
    before = read_fingerprint(args.db)
    totals = replay(args.broker, args.topic, args.into or args.db, args.since_minutes, stop_at)
    after = read_fingerprint(args.into or args.db)

    print("replayed:", dict(totals))
    print(f"live warehouse:  {before[0]} rows, hash {before[1]}")
    print(f"after replay:    {after[0]} rows, hash {after[1]}")
    if before == after:
        print("MATCH: replay changed nothing")
    else:
        print("DIFFERENT: if old messages have expired from the topic, a rebuild will be "
              "missing them. Otherwise the consumer had missed or misapplied something.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
