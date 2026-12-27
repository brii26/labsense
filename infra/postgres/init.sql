-- Create separate databases for LabSense platform components
CREATE DATABASE airflow;
CREATE DATABASE mlflow;
CREATE DATABASE feast_online;

\connect labsense

-- Dead-letter queue mirror for querying malformed messages against truth log
CREATE TABLE IF NOT EXISTS dlq (
    id BIGSERIAL PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    raw_payload TEXT NOT NULL,
    error_reason TEXT NOT NULL,
    kafka_partition INT,
    kafka_offset BIGINT
);

CREATE INDEX IF NOT EXISTS idx_dlq_received_at ON dlq (received_at);

-- Quarantined rows that failed Great Expectations quality gate rules
CREATE TABLE IF NOT EXISTS quarantine (
    id BIGSERIAL PRIMARY KEY,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    partition_key TEXT NOT NULL,
    rule_name TEXT NOT NULL,
    moteid INT,
    event_time TIMESTAMPTZ,
    raw_payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_quarantine_partition_key ON quarantine (partition_key);

-- Received fault alerts for operational inspection and truth-log matching
CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    alert_id TEXT UNIQUE NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    moteid INT NOT NULL,
    location_x DOUBLE PRECISION,
    location_y DOUBLE PRECISION,
    window_time TIMESTAMPTZ,
    anomalous_features JSONB,
    fault_score DOUBLE PRECISION NOT NULL,
    raw_payload JSONB
);

CREATE INDEX IF NOT EXISTS idx_alerts_moteid_window ON alerts (moteid, window_time);
