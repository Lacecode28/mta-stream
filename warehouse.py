"""Everything that touches DuckDB. consumer.py and replay.py share this code,
so a replay follows exactly the same rules as live processing."""
import json
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

import duckdb

SCHEMA = Path(__file__).with_name("schema.sql").read_text()
KEY = ("trip_id", "stop_id", "start_date", "train_id")
REQUIRED_TEXT = KEY
OPTIONAL_TEXT = ("route_id",)
OPTIONAL_INT = ("arrival_time", "departure_time", "ingested_at")
KNOWN = {*REQUIRED_TEXT, *OPTIONAL_TEXT, *OPTIONAL_INT, "feed_ts"}


@contextmanager
def open_db(path, read_only=False, wait_seconds=30):
    """Open the database briefly, then let go of it.

    DuckDB lets only one process hold a file open for writing. If the consumer kept
    its connection, monitor.py could never read. So everyone opens, works, closes,
    and retries for a while if another process has the file.
    """
    deadline = time.time() + wait_seconds
    while True:
        try:
            con = duckdb.connect(str(path), read_only=read_only)
            break
        except duckdb.IOException as exc:
            if "lock" not in str(exc).lower() or time.time() > deadline:
                raise
            time.sleep(0.1)
    try:
        yield con
    finally:
        con.close()


def init_db(path):
    with open_db(path) as con:
        con.execute(SCHEMA)


def is_int(value):
    # The range check matters: a number too big for BIGINT would fail the whole batch.
    return isinstance(value, int) and not isinstance(value, bool) and abs(value) < 2**63


def parse_event(raw):
    """Turn message bytes into a clean dict, or raise ValueError saying what is wrong."""
    if raw is None:
        raise ValueError("empty message")
    try:
        ev = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"not valid JSON: {exc}") from None
    if not isinstance(ev, dict):
        raise ValueError("JSON is not an object")

    for field in REQUIRED_TEXT:
        if not isinstance(ev.get(field), str) or not ev[field]:
            raise ValueError(f"missing or invalid {field}")
    if not is_int(ev.get("feed_ts")) or ev["feed_ts"] <= 0:
        raise ValueError("missing or invalid feed_ts")
    for field in OPTIONAL_TEXT:
        if ev.get(field) is not None and not isinstance(ev[field], str):
            raise ValueError(f"{field} should be text")
    for field in OPTIONAL_INT:
        if ev.get(field) is not None and not is_int(ev[field]):
            raise ValueError(f"{field} should be a whole number")

    clean = {field: ev.get(field) for field in KNOWN}
    unknown = {k: v for k, v in ev.items() if k not in KNOWN}
    clean["extra"] = json.dumps(unknown, sort_keys=True) if unknown else None
    return clean


def _current_versions(con, keys):
    """{key: (feed_ts, arrival, departure)} for keys already in the table."""
    if not keys:
        return {}
    trips, stops, dates, trains = (list(col) for col in zip(*keys))
    rows = con.execute(
        """
        SELECT s.trip_id, s.stop_id, s.start_date, s.train_id,
               s.feed_ts, s.arrival_time, s.departure_time
        FROM stop_times s
        JOIN (SELECT unnest(?::VARCHAR[]) AS trip_id,
                     unnest(?::VARCHAR[]) AS stop_id,
                     unnest(?::VARCHAR[]) AS start_date,
                     unnest(?::VARCHAR[]) AS train_id) k
        USING (trip_id, stop_id, start_date, train_id)
        """,
        [trips, stops, dates, trains],
    ).fetchall()
    return {row[:4]: row[4:] for row in rows}


def apply_batch(con, records, save_offsets=True):
    """Apply Kafka records in one transaction. Safe to call again with the same records.

    Each record needs .topic, .partition, .offset and .value (bytes).
    Returns counts: new, updated, duplicate, collision, late, bad.
    """
    stats = Counter(new=0, updated=0, duplicate=0, collision=0, late=0, bad=0)
    events, bad, next_offsets = [], [], {}

    for rec in records:
        tp = (rec.topic, rec.partition)
        next_offsets[tp] = max(next_offsets.get(tp, 0), rec.offset + 1)
        try:
            ev = parse_event(rec.value)
        except ValueError as exc:
            raw = None if rec.value is None else rec.value.decode("utf-8", "replace")
            bad.append((rec.topic, rec.partition, rec.offset, raw, str(exc)))
            stats["bad"] += 1
            continue
        ev["kafka_offset"] = rec.offset
        ev["record"] = rec
        events.append(ev)

    con.execute("BEGIN")
    try:
        # Sort each event into new / updated / duplicate / late, and keep only the
        # winner for each key. Event time (feed_ts) decides, not arrival order.
        keys = {tuple(ev[f] for f in KEY) for ev in events}
        versions = _current_versions(con, keys)
        winners = {}
        for ev in events:
            key = tuple(ev[f] for f in KEY)
            current = versions.get(key)
            version = (ev["feed_ts"], ev["arrival_time"], ev["departure_time"])
            if current is None:
                stats["new"] += 1
            elif ev["feed_ts"] > current[0]:
                stats["updated"] += 1
            elif ev["feed_ts"] == current[0] and version != current:
                # Same key and snapshot, different times: our key is not unique.
                # Keep the evidence instead of calling it a duplicate.
                stats["collision"] += 1
                rec = ev["record"]
                bad.append((rec.topic, rec.partition, rec.offset,
                            rec.value.decode("utf-8", "replace"), "key collision"))
                continue
            elif ev["feed_ts"] == current[0]:
                stats["duplicate"] += 1
                continue
            else:
                stats["late"] += 1
                continue
            versions[key] = version
            winners[key] = ev

        if winners:
            cols = [
                "trip_id", "stop_id", "start_date", "train_id", "route_id", "arrival_time",
                "departure_time", "feed_ts", "ingested_at", "kafka_offset", "extra",
            ]
            ints = {"arrival_time", "departure_time", "feed_ts", "ingested_at", "kafka_offset"}
            select = ", ".join(
                f"unnest(?::{'BIGINT' if c in ints else 'VARCHAR'}[])" for c in cols
            )
            updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c not in KEY)
            con.execute(
                f"""
                INSERT INTO stop_times ({", ".join(cols)}) SELECT {select}
                ON CONFLICT (trip_id, stop_id, start_date, train_id) DO UPDATE SET {updates}
                WHERE excluded.feed_ts > stop_times.feed_ts
                """,
                [[ev[c] for ev in winners.values()] for c in cols],
            )
        for row in bad:
            con.execute("INSERT INTO bad_events VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING", row)
        if save_offsets:
            for (topic, partition), nxt in next_offsets.items():
                con.execute(
                    """
                    INSERT INTO consumer_offsets VALUES (?, ?, ?)
                    ON CONFLICT (topic, kafka_partition)
                    DO UPDATE SET next_offset = excluded.next_offset
                    """,
                    [topic, partition, nxt],
                )
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    return stats


def load_offsets(con, topic):
    return dict(
        con.execute(
            "SELECT kafka_partition, next_offset FROM consumer_offsets WHERE topic = ?", [topic]
        ).fetchall()
    )


def fingerprint(con):
    """(row count, content hash) of stop_times, to prove two tables match.

    kafka_offset and ingested_at are left out: they describe delivery, not the data.
    """
    return con.execute(
        """
        SELECT count(*), coalesce(bit_xor(hash(trip_id, stop_id, start_date, train_id, route_id,
               arrival_time, departure_time, feed_ts, extra)), 0)
        FROM stop_times
        """
    ).fetchone()
