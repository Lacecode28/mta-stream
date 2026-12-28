"""Poll the MTA feed and publish one event per upcoming stop to Redpanda."""
import argparse
import json
import time

import requests
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.transit import gtfs_realtime_pb2
from kafka import KafkaProducer

URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs"
TOPIC = "mta.trip_updates.v2"
POLL_SECONDS = 15


def _nyct_trip_class():
    """The MTA adds train_id to each trip as extension field 1001. The standard
    library doesn't know about it, so describe just the part we need."""
    f = descriptor_pb2.FileDescriptorProto(name="mta_mini.proto", package="mta_mini")
    f.message_type.add(name="Nyct").field.add(name="train_id", number=1, type=9, label=1)
    f.message_type.add(name="Trip").field.add(
        name="nyct", number=1001, type=11, label=1, type_name=".mta_mini.Nyct")
    pool = descriptor_pool.DescriptorPool()
    pool.Add(f)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("mta_mini.Trip"))


NyctTrip = _nyct_trip_class()


def fetch_feed():
    resp = requests.get(URL, timeout=10)
    resp.raise_for_status()
    return resp.content


def parse_feed(content, ingested_at):
    """Raw protobuf bytes -> (feed timestamp, list of events)."""
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(content)
    feed_ts = feed.header.timestamp
    events = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        train_id = NyctTrip.FromString(tu.trip.SerializeToString()).nyct.train_id
        for stu in tu.stop_time_update:
            # "or None": an unset time reads as 0, which would look like 1970.
            arrival = stu.arrival.time or None if stu.HasField("arrival") else None
            departure = stu.departure.time or None if stu.HasField("departure") else None
            events.append(
                {
                    "trip_id": tu.trip.trip_id,
                    "train_id": train_id,
                    "route_id": tu.trip.route_id,
                    "start_date": tu.trip.start_date,
                    "stop_id": stu.stop_id,
                    "arrival_time": arrival,
                    "departure_time": departure,
                    "feed_ts": feed_ts,
                    "ingested_at": ingested_at,
                }
            )
    return feed_ts, events


def publish(producer, topic, events):
    futures = [
        producer.send(
            topic, key="|".join((e["trip_id"], e["stop_id"], e["start_date"], e["train_id"])), value=e)
        for e in events
    ]
    producer.flush()
    for future in futures:
        future.get(timeout=10)  # flush() alone hides failed sends; this raises them


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--broker", default="localhost:19092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--naive", action="store_true",
                    help="republish unchanged snapshots too, to create duplicates on purpose")
    args = ap.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    last_feed_ts = None
    try:
        while True:
            try:
                feed_ts, events = parse_feed(fetch_feed(), int(time.time()))
                now = time.strftime("%H:%M:%S")
                if feed_ts == last_feed_ts and not args.naive:
                    print(f"{now} snapshot unchanged, skipped")
                else:
                    publish(producer, args.topic, events)
                    last_feed_ts = feed_ts  # only after success, so a failure is retried
                    print(f"{now} published {len(events)} events")
            except Exception as exc:
                print("poll failed:", exc)
            time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        producer.close(timeout=5)


if __name__ == "__main__":
    main()
