-- One row per (trip, stop, service day): the newest prediction we have seen.
-- The primary key is the dedup key.
CREATE TABLE IF NOT EXISTS stop_times (
    trip_id        VARCHAR NOT NULL,
    stop_id        VARCHAR NOT NULL,
    start_date     VARCHAR NOT NULL,
    train_id       VARCHAR NOT NULL,  -- two trains can share a trip_id
    route_id       VARCHAR,
    arrival_time   BIGINT,           -- epoch seconds; NULL when the feed omits it
    departure_time BIGINT,           -- epoch seconds; NULL at a trip's last stop
    feed_ts        BIGINT NOT NULL,  -- event time: when the MTA made the snapshot
    ingested_at    BIGINT,           -- processing time: when our producer read it
    kafka_offset   BIGINT NOT NULL,  -- lets you trace a row to its message
    extra          VARCHAR,          -- JSON of fields we don't know yet (schema drift)
    PRIMARY KEY (trip_id, stop_id, start_date, train_id)
);

-- Messages we could not use, kept for inspection instead of crashing or vanishing.
CREATE TABLE IF NOT EXISTS bad_events (
    topic            VARCHAR NOT NULL,
    kafka_partition  INTEGER NOT NULL,
    kafka_offset     BIGINT NOT NULL,
    raw              VARCHAR,
    error            VARCHAR,
    PRIMARY KEY (topic, kafka_partition, kafka_offset)
);

-- Our read position. Saved in the same transaction as the rows, so the data and
-- the position can never disagree, even after a crash.
CREATE TABLE IF NOT EXISTS consumer_offsets (
    topic            VARCHAR NOT NULL,
    kafka_partition  INTEGER NOT NULL,
    next_offset      BIGINT NOT NULL,
    PRIMARY KEY (topic, kafka_partition)
);

-- The feed keeps listing some stops after their time has passed. We keep those
-- rows, and filter them out here. "Now" is the newest snapshot, not the wall clock.
CREATE OR REPLACE VIEW upcoming_arrivals AS
SELECT route_id, trip_id, train_id, stop_id, start_date, arrival_time,
       arrival_time - feed_ts AS seconds_away
FROM stop_times
WHERE feed_ts = (SELECT max(feed_ts) FROM stop_times)
  AND arrival_time >= feed_ts;
