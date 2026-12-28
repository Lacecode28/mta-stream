import time
from collections import defaultdict

import requests
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.transit import gtfs_realtime_pb2

URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs"
POLLS, WAIT = 8, 20

# The MTA adds its ownn data to each trip as field 1001: train_id (1), is_assigned (2).
# The standard library doesn't know it, so describe just those parts here.
f = descriptor_pb2.FileDescriptorProto(name="mta_mini.proto", package="mta_mini")
nyct = f.message_type.add(name="Nyct")
nyct.field.add(name="train_id", number=1, type=9, label=1)
nyct.field.add(name="is_assigned", number=2, type=8, label=1)
trip = f.message_type.add(name="Trip")
trip.field.add(name="nyct", number=1001, type=11, label=1, type_name=".mta_mini.Nyct")
pool = descriptor_pool.DescriptorPool()
pool.Add(f)
Trip = message_factory.GetMessageClass(pool.FindMessageTypeByName("mta_mini.Trip"))

ids_seen = defaultdict(set)
shared = split = missing = total = 0
examples = {}
for n in range(POLLS):
    resp = requests.get(URL, timeout=10)
    resp.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(resp.content)
    groups = defaultdict(list)
    for e in feed.entity:
        if e.HasField("trip_update"):
            t = e.trip_update.trip
            x = Trip.FromString(t.SerializeToString()).nyct
            groups[t.trip_id, t.start_date].append((x.train_id, x.is_assigned))
            total += 1
            missing += x.train_id == ""
    for key, trains in groups.items():
        if len(trains) > 1:
            shared += 1
            split += len({t[0] for t in trains}) == len(trains)
            examples[key] = trains
        else:
            ids_seen[key].add(trains[0][0])
    print(f"poll {n + 1} of {POLLS}: {len(groups)} trips")
    if n + 1 < POLLS:
        time.sleep(WAIT)

print("trips read:", total, "| without a train_id:", missing)
print("shared trip_ids:", shared, "| told apart by train_id:", split)
print("trips whose train_id changed:", sum(len(v) > 1 for v in ids_seen.values()))
for key, trains in list(examples.items())[:5]:
    print(key, trains)

