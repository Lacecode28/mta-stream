import time
import requests
from google.transit import gtfs_realtime_pb2

# Feed for the numbered lines (1, 2, 3, 4, 5, 6, 7, S)
URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs"

resp = requests.get(URL, timeout=10)
print("HTTP status:", resp.status_code)
resp.raise_for_status()

feed = gtfs_realtime_pb2.FeedMessage()
feed.ParseFromString(resp.content)

header_ts = feed.header.timestamp
print("Feed timestamp:", header_ts, f"({int(time.time()) - header_ts}s old)")
print("Total entities:", len(feed.entity))

counts = {"trip_update": 0, "vehicle": 0, "alert": 0}
for e in feed.entity:
    for kind in counts:
        if e.HasField(kind):
            counts[kind] += 1
print("By type:", counts)

# Show the first trip update in full
for e in feed.entity:
    if e.HasField("trip_update"):
        print("\n--- Sample trip_update ---")
        print(e)
        break



