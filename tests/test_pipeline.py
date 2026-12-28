import json
import random
import sys
from collections import namedtuple
from pathlib import Path

import pytest
from google.transit import gtfs_realtime_pb2

sys.path.insert(0, str(Path(__file__).parents[1]))
import warehouse
from consumer import start_position
from monitor import evaluate
from producer import parse_feed

Rec = namedtuple("Rec", "topic partition offset value")


def event(feed_ts=1000, arrival=1500, **changes):
    return {
        "trip_id": "111600_6..S04X001", "route_id": "6", "start_date": "20261011",
        "stop_id": "639S", "train_id": "06 1", "arrival_time": arrival, "departure_time": arrival,
        "feed_ts": feed_ts, "ingested_at": 1003, **changes,
    }


def rec(offset, value):
    if not isinstance(value, bytes):
        value = json.dumps(value).encode()
    return Rec("t", 0, offset, value)


@pytest.fixture
def con(tmp_path):
    path = tmp_path / "test.duckdb"
    warehouse.init_db(path)
    with warehouse.open_db(path) as c:
        yield c


def arrivals(con):
    return con.execute("SELECT arrival_time FROM stop_times").fetchall()


def test_duplicates_become_one_row(con):
    stats = warehouse.apply_batch(con, [rec(0, event()), rec(1, event())])
    assert (stats["new"], stats["duplicate"]) == (1, 1)
    assert warehouse.apply_batch(con, [rec(2, event())])["duplicate"] == 1
    assert arrivals(con) == [(1500,)]


def test_trains_sharing_a_trip_id_are_both_kept(con):
    stats = warehouse.apply_batch(con, [
        rec(0, event(arrival=1500, train_id="05 1")), rec(1, event(arrival=1862, train_id="05 2")),
    ])
    assert stats["new"] == 2
    assert sorted(arrivals(con)) == [(1500,), (1862,)]


@pytest.mark.parametrize("same_batch", [True, False])
def test_key_collision_is_recorded_not_hidden(con, same_batch):
    a, b = rec(0, event(arrival=1500)), rec(1, event(arrival=1862))
    batches = [[a, b]] if same_batch else [[a], [b]]
    totals = [warehouse.apply_batch(con, x) for x in batches]
    assert sum(t["collision"] for t in totals) == 1
    assert sum(t["duplicate"] for t in totals) == 0
    assert con.execute("SELECT kafka_offset, error FROM bad_events").fetchall() == [(1, "key collision")]


def test_newer_snapshot_wins(con):
    warehouse.apply_batch(con, [rec(0, event(1000, 1500))])
    assert warehouse.apply_batch(con, [rec(1, event(1030, 1560))])["updated"] == 1
    assert arrivals(con) == [(1560,)]


@pytest.mark.parametrize("same_batch", [True, False])
def test_late_event_does_not_overwrite(con, same_batch):
    newer, older = rec(0, event(1030, 1560)), rec(1, event(1000, 1500))
    batches = [[newer, older]] if same_batch else [[newer], [older]]
    assert sum(warehouse.apply_batch(con, b)["late"] for b in batches) == 1
    assert arrivals(con) == [(1560,)]


def test_any_order_gives_the_same_table(con, tmp_path):
    records = [
        rec(i, event(1000 + 30 * (i % 10), 1500 + i % 10, stop_id=f"S{i % 7}"))
        for i in range(140)
    ]
    warehouse.apply_batch(con, records)
    expected = warehouse.fingerprint(con)
    for seed in range(5):
        shuffled = records[:]
        random.Random(seed).shuffle(shuffled)
        path = tmp_path / f"{seed}.duckdb"
        warehouse.init_db(path)
        with warehouse.open_db(path) as other:
            for i in range(0, len(shuffled), 25):
                warehouse.apply_batch(other, shuffled[i:i + 25])
            assert warehouse.fingerprint(other) == expected


def test_replay_changes_nothing_and_keeps_position(con):
    records = [rec(0, event(1000)), rec(1, b"junk"), rec(2, event(1030, 1560))]
    warehouse.apply_batch(con, records)
    before = warehouse.fingerprint(con)
    warehouse.apply_batch(con, records[:2], save_offsets=False)
    assert warehouse.fingerprint(con) == before
    assert warehouse.load_offsets(con, "t") == {0: 3}
    assert con.execute("SELECT count(*) FROM bad_events").fetchone() == (1,)


def test_crash_saves_neither_rows_nor_position(con):
    con.execute("DROP TABLE consumer_offsets")  # makes the last step of the batch fail
    with pytest.raises(Exception):
        warehouse.apply_batch(con, [rec(0, event())])
    assert arrivals(con) == []


@pytest.mark.parametrize("value", [
    b"not json", b"[1, 2]", b"\xff\xfe", b"NaN", event(trip_id=""), event(train_id=""), event(feed_ts=None),
    event(arrival="soon"), event(arrival=2**70), event(route_id=6), {"trip_id": "x"},
])
def test_bad_events_are_quarantined(con, value):
    stats = warehouse.apply_batch(con, [rec(0, value), rec(1, event())])
    assert (stats["bad"], stats["new"]) == (1, 1)


def test_tombstone_is_quarantined(con):
    assert warehouse.apply_batch(con, [Rec("t", 0, 0, None)])["bad"] == 1


def test_new_field_is_kept(con):
    warehouse.apply_batch(con, [rec(0, event(track="4"))])
    extra = con.execute("SELECT extra FROM stop_times").fetchone()[0]
    assert json.loads(extra) == {"track": "4"}


def test_past_stops_are_not_upcoming(con):
    warehouse.apply_batch(con, [
        rec(0, event(1000, 900, stop_id="past")), rec(1, event(1000, 1100, stop_id="next")),
    ])
    assert con.execute("SELECT stop_id, seconds_away FROM upcoming_arrivals").fetchall() == [("next", 100)]


def test_start_position():
    assert start_position(None, 5, 100) == 5
    assert start_position(50, 5, 100) == 50
    assert start_position(2, 5, 100) == 5
    with pytest.raises(SystemExit):
        start_position(101, 0, 100)


def test_parse_feed():
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "1.0"
    feed.header.timestamp = 1000
    entity = feed.entity.add(id="000001")
    entity.trip_update.trip.trip_id = "T"
    # extension field 1001 holding train_id "05 1", as the MTA sends it
    entity.trip_update.trip.MergeFromString(b"\xca\x3e\x06\x0a\x0405 1")
    stop = entity.trip_update.stop_time_update.add(stop_id="640S")
    stop.arrival.time = 1200
    feed.entity.add(id="000002").vehicle.trip.trip_id = "T"

    feed_ts, events = parse_feed(feed.SerializeToString(), ingested_at=1003)
    assert feed_ts == 1000
    assert len(events) == 1
    assert events[0]["train_id"] == "05 1"
    assert (events[0]["arrival_time"], events[0]["departure_time"]) == (1200, None)


def test_monitor_flags_each_problem():
    limits = dict(max_age=120, max_lag=100, max_bad_pct=1.0)
    ok = lambda **kw: [c[0] for c in evaluate(**{**dict(
        now=1000, newest_feed_ts=990, lag=0, total=1000, bad=0), **kw}, **limits)]
    assert ok() == [True, True, True]
    assert ok(newest_feed_ts=500) == [False, True, True]
    assert ok(newest_feed_ts=None) == [False, True, True]
    assert ok(lag=101) == [True, False, True]
    assert ok(bad=50) == [True, True, False]
