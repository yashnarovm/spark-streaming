-- ClickHouse table schema for processed events

CREATE DATABASE IF NOT EXISTS events;

CREATE TABLE IF NOT EXISTS events.processed_events
(
    event_id String,
    user_id String,
    session_id Nullable(String),
    event_type String,
    event_ts DateTime,
    processing_ts DateTime,
    metadata Map(String, String),
    properties Map(String, String),
    user_segment Nullable(String),
    user_tier Nullable(String),
    geo_country Nullable(String),
    device_type Nullable(String),
    ml_score Nullable(Float64),
    ml_prediction Nullable(String),
    ml_model_version Nullable(String)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_ts)
ORDER BY (user_id, event_ts)
TTL event_ts + INTERVAL 1 YEAR;

-- Aggregations table
CREATE TABLE IF NOT EXISTS events.aggregations
(
    user_id String,
    window_start DateTime,
    window_end DateTime,
    event_count UInt64,
    unique_event_types UInt32,
    session_count UInt64,
    user_segment Nullable(String),
    aggregation_type String,
    aggregation_ts DateTime
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (user_id, window_start)
TTL window_start + INTERVAL 6 MONTH;

