CREATE DATABASE IF NOT EXISTS observability;

CREATE TABLE IF NOT EXISTS observability.telemetry_stream
(
    ts        DateTime64(3),
    service   LowCardinality(String),
    trace_id  String,
    payload   String
)
ENGINE = MergeTree()
ORDER BY (service, ts);
