CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Raw valid readings.
-- The primary key is what makes writes idempotent: replaying a batch after a
-- restart hits the same key instead of adding a second row. TimescaleDB
-- requires every unique key on a hypertable to include the time column.
CREATE TABLE sensor_readings (
    machine_id   TEXT             NOT NULL,
    sensor_type  TEXT             NOT NULL,
    event_time   TIMESTAMPTZ      NOT NULL,
    value        DOUBLE PRECISION NOT NULL,
    ingested_at  TIMESTAMPTZ      NOT NULL DEFAULT clock_timestamp(),  -- latency = ingested_at - event_time
    PRIMARY KEY (machine_id, sensor_type, event_time)
);
SELECT create_hypertable('sensor_readings', by_range('event_time', INTERVAL '1 day'));

-- One row per machine, sensor and minute. Spark rewrites a row as late data
-- arrives, so writes here are upserts.
CREATE TABLE sensor_metrics_1m (
    machine_id    TEXT             NOT NULL,
    sensor_type   TEXT             NOT NULL,
    window_start  TIMESTAMPTZ      NOT NULL,
    avg_value     DOUBLE PRECISION NOT NULL,
    min_value     DOUBLE PRECISION NOT NULL,
    max_value     DOUBLE PRECISION NOT NULL,
    stddev_value  DOUBLE PRECISION,            -- NULL for a single reading; needed for z-scores
    reading_count BIGINT           NOT NULL,
    updated_at    TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (machine_id, sensor_type, window_start)
);
SELECT create_hypertable('sensor_metrics_1m', by_range('window_start', INTERVAL '1 day'));

-- Low volume, so a regular table is enough.
CREATE TABLE anomalies (
    machine_id   TEXT             NOT NULL,
    sensor_type  TEXT             NOT NULL,
    event_time   TIMESTAMPTZ      NOT NULL,
    rule         TEXT             NOT NULL CHECK (rule IN ('zscore', 'threshold')),
    value        DOUBLE PRECISION NOT NULL,
    score        DOUBLE PRECISION,             -- z-score; NULL for the threshold rule
    detected_at  TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (machine_id, sensor_type, event_time, rule)
);
CREATE INDEX anomalies_event_time_idx ON anomalies (event_time DESC);

-- One row per invalid record. The records themselves are in the Kafka topic
-- sensor-readings-dlq; this table exists so they can be counted and charted.
CREATE TABLE dead_letters (
    source_partition INTEGER     NOT NULL,
    source_offset    BIGINT      NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL,
    error_reason     TEXT        NOT NULL,
    PRIMARY KEY (source_partition, source_offset)
);
CREATE INDEX dead_letters_received_at_idx ON dead_letters (received_at DESC);
