""" This file reads events fron Redpanda abd upsert them into DuckDB."""
import argparse
import time
from collections import Counter

from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaError

import warehouse

# The Redpanda topic (message log) that producer.py writes to.
TOPIC = "mta.trip_updates.v2"


def open_topic(broker, topic):
    """Returns (consumer, first offsets, end offsets) with every partition assigned."""
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=broker,
            group_id=None,             # we track our own position in DuckDB
            enable_auto_commit=False,
            max_poll_records=5000,
        )
    except KafkaError as exc:
        raise SystemExit(f"Can't reach Redpanda at {broker} ({exc}). Is Docker running? "
                         "Try: docker compose up -d")
    partitions = consumer.partitions_for_topic(topic)
    if not partitions:
        consumer.close()
        raise SystemExit(f"Topic {topic!r} not found on {broker}. Create it first.")
    tps = [TopicPartition(topic, p) for p in sorted(partitions)]
    consumer.assign(tps)
    return consumer, consumer.beginning_offsets(tps), consumer.end_offsets(tps)


def start_position(saved, first, end):
    """Where to start reading one partition, given what the broker still has."""
    if saved is None:
        return first
    if saved > end:
        raise SystemExit(
            f"Saved offset {saved} is past the end of the topic ({end}). The topic was "
            "probably deleted and recreated. Move warehouse.duckdb aside and start again."
        )
    if saved < first:
        print(f"WARNING: offsets {saved} to {first - 1} expired before we read them")
        return first
    return saved


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--broker", default="localhost:19092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--db", default="warehouse.duckdb")
    ap.add_argument("--once", action="store_true", help="stop when caught up")
    args = ap.parse_args()

    warehouse.init_db(args.db)
    with warehouse.open_db(args.db) as con:
        saved = warehouse.load_offsets(con, args.topic)

    consumer, first, end = open_topic(args.broker, args.topic)
    totals = Counter()
    try:
        for tp in first:
            pos = start_position(saved.get(tp.partition), first[tp], end[tp])
            consumer.seek(tp, pos)
            print(f"partition {tp.partition}: starting at offset {pos} (end is {end[tp]})")

        while True:
            polled = consumer.poll(timeout_ms=1000)
            records = [rec for recs in polled.values() for rec in recs]
            if records:
                with warehouse.open_db(args.db) as con:
                    stats = warehouse.apply_batch(con, records)
                totals.update(stats)
                counts = "  ".join(f"{k}={v}" for k, v in stats.items())
                print(f"{time.strftime('%H:%M:%S')} read={len(records)}  {counts}")
            if args.once and all(consumer.position(tp) >= end[tp] for tp in end):
                break
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        consumer.close()
    print("totals:", dict(totals))


if __name__ == "__main__":
    main()
