CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS telemetry_raw (
    device_id TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    vibration_amplitude DOUBLE PRECISION NOT NULL,
    status_code INTEGER NOT NULL
);

SELECT create_hypertable('telemetry_raw', 'timestamp', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_telemetry_raw_device_time
    ON telemetry_raw (device_id, timestamp DESC);

CREATE TABLE IF NOT EXISTS telemetry_aggregates (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    metric_name TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    device_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_telemetry_aggregates_window
    ON telemetry_aggregates (window_end DESC, metric_name);

CREATE TABLE IF NOT EXISTS anomaly_events (
    device_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    threshold DOUBLE PRECISION NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_anomaly_events_detected
    ON anomaly_events (detected_at DESC);
