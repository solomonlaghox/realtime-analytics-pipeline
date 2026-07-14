-- Setup database extensions
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- Create core telemetry events table
CREATE TABLE IF NOT EXISTS telemetry_events (
    time TIMESTAMPTZ NOT NULL,
    event_id UUID NOT NULL,
    user_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    payload JSONB NOT NULL,
    metadata JSONB,
    -- In TimescaleDB, any primary key must include the time partitioning column
    PRIMARY KEY (time, event_id)
);

-- Convert standard table into a TimescaleDB Hypertable
-- Partitions data automatically in 1-day chunks by default
SELECT create_hypertable('telemetry_events', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);

-- Create secondary indexes for analytical querying patterns
-- 1. Index optimized for fetching user-specific chronological event timelines
CREATE INDEX IF NOT EXISTS idx_telemetry_events_user_time 
ON telemetry_events (user_id, time DESC);

-- 2. Index optimized for filtering and aggregating by event types over time
CREATE INDEX IF NOT EXISTS idx_telemetry_events_type_time 
ON telemetry_events (event_type, time DESC);

-- Enable TimescaleDB Native Compression
-- Compression converts row-based data into highly efficient columnar storage, typically saving 90%+ space
ALTER TABLE telemetry_events SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'user_id, event_type',
    timescaledb.compress_orderby = 'time DESC'
);

-- Add compression policy: compress chunks older than 7 days
SELECT add_compression_policy('telemetry_events', INTERVAL '7 days', if_not_exists => TRUE);

-- Add retention policy: automatically prune chunks older than 90 days to control disk usage
SELECT add_retention_policy('telemetry_events', INTERVAL '90 days', if_not_exists => TRUE);


-- CONTINUOUS AGGREGATES (Real-time rollup views)
-- This enables fast dashboard rendering by pre-aggregating high-frequency events into 5-minute buckets
CREATE MATERIALIZED VIEW IF NOT EXISTS telemetry_events_5m_rollup
WITH (timescaledb.continuous) AS
SELECT 
    time_bucket('5 minutes', time) AS bucket,
    event_type,
    COUNT(*) AS total_count,
    COUNT(DISTINCT user_id) AS unique_users
FROM telemetry_events
GROUP BY bucket, event_type
WITH NO DATA;

-- Schedule continuous aggregate refresh policy
-- Refreshes the rollup bucket every 5 minutes, covering the last 1 hour of data to account for late-arriving events
SELECT add_continuous_aggregate_policy('telemetry_events_5m_rollup',
    start_offset => INTERVAL '1 hour',
    end_offset => INTERVAL '0 seconds',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists => TRUE
);
