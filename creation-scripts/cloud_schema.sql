-- =====================================================================
-- SMART HOUSE DIGITAL TWIN — CLOUD LAYER SCHEMA
-- Postgres 15+ with TimescaleDB extension
-- =====================================================================
-- Responsibilities of the cloud layer:
--   - System of record for structural metadata (houses, rooms, devices)
--   - Long-term, compressed, downsampled history of all sensor data
--   - Receives batched uploads from edge nodes (idempotent)
--   - Serves the digital-twin UI/API and analytics
-- =====================================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- =====================================================================
-- 1. STRUCTURAL / METADATA LAYER (source of truth)
-- =====================================================================

CREATE TABLE houses (
    house_id        UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name            TEXT NOT NULL,
    timezone        TEXT NOT NULL DEFAULT 'UTC',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE users (
    user_id         UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name            TEXT NOT NULL,
    email           TEXT NOT NULL,
    password_hash   TEXT NOT NULL,
    role            TEXT NOT NULL DEFAULT 'OWNER',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX uidx_users_email_lower ON users (lower(email));

CREATE TABLE rooms (
    room_id         UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    house_id        UUID NOT NULL REFERENCES houses(house_id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    floor           INT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE sensor_types (
    sensor_type_id  SERIAL PRIMARY KEY,
    name            TEXT UNIQUE NOT NULL,
    unit            TEXT,
    value_kind      TEXT NOT NULL CHECK (value_kind IN ('numeric','boolean','enum','json')),
    sample_interval_hint INTERVAL
);

CREATE TABLE edge_nodes (
    edge_node_id    UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    house_id        UUID NOT NULL REFERENCES houses(house_id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    last_seen_at    TIMESTAMPTZ,
    last_sync_at    TIMESTAMPTZ,
    software_version TEXT,
    api_key_hash    TEXT NOT NULL             -- scoped credential for this hub; never a house-wide key
);

CREATE TABLE devices (
    device_id       UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    house_id        UUID NOT NULL REFERENCES houses(house_id) ON DELETE CASCADE,
    room_id         UUID REFERENCES rooms(room_id) ON DELETE SET NULL,
    sensor_type_id  INT NOT NULL REFERENCES sensor_types(sensor_type_id),
    external_id     TEXT NOT NULL,
    display_name    TEXT,
    edge_node_id    UUID REFERENCES edge_nodes(edge_node_id),
    is_active       BOOLEAN NOT NULL DEFAULT true,
    installed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    metadata        JSONB DEFAULT '{}',
    UNIQUE (house_id, external_id)
);

CREATE INDEX idx_devices_house ON devices(house_id);
CREATE INDEX idx_devices_room ON devices(room_id);
CREATE INDEX idx_devices_edge_node ON devices(edge_node_id);

-- =====================================================================
-- 1A. USER ALERTS
-- =====================================================================

CREATE TABLE alerts (
    alert_id                TEXT PRIMARY KEY,
    user_id                 TEXT NOT NULL,
    title                   TEXT NOT NULL,
    description             TEXT NOT NULL,
    severity                TEXT NOT NULL CHECK (severity IN ('CRITICAL', 'WARNING', 'INFO')),
    status                  TEXT NOT NULL CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'DISMISSED')),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    device_id               TEXT,
    correlated_sensor_count INTEGER NOT NULL DEFAULT 1 CHECK (correlated_sensor_count >= 0)
);

CREATE INDEX idx_alerts_user_created_at ON alerts(user_id, created_at DESC);

-- Row-Level Security groundwork: every tenant-scoped table should be
-- filterable by house_id so a multi-house cloud deployment can isolate
-- tenants cleanly. Enable + write policies once your auth model is set:
-- ALTER TABLE devices ENABLE ROW LEVEL SECURITY;

-- =====================================================================
-- 2. LONG-TERM SENSOR READINGS (hypertable, system of record)
-- =====================================================================

CREATE TABLE sensor_readings (
    device_id       UUID            NOT NULL,
    event_time      TIMESTAMPTZ     NOT NULL,
    ingested_at     TIMESTAMPTZ     NOT NULL DEFAULT now(),
    value_numeric   DOUBLE PRECISION,
    value_bool      BOOLEAN,
    value_text      TEXT,
    value_json      JSONB,
    quality         SMALLINT DEFAULT 100,
    source_edge_node UUID,
    dedup_key       TEXT                        -- carried through from edge for idempotent upload
);

SELECT create_hypertable('sensor_readings', 'event_time', chunk_time_interval => INTERVAL '1 day');

-- Idempotency: an edge batch uploaded twice (e.g. ack lost mid-sync)
-- must not double-insert. ON CONFLICT DO NOTHING against this index.
CREATE UNIQUE INDEX uidx_sensor_readings_dedup
    ON sensor_readings (device_id, event_time, COALESCE(dedup_key, ''));

CREATE INDEX idx_sensor_readings_device_time
    ON sensor_readings (device_id, event_time DESC);

-- Compression: compress chunks older than 7 days
ALTER TABLE sensor_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'device_id'
);
SELECT add_compression_policy('sensor_readings', INTERVAL '7 days');

-- Retention: drop raw data older than 90 days (adjust to your cold-storage plan;
-- e.g. export to Parquet/S3 before dropping if you need data beyond this window)
SELECT add_retention_policy('sensor_readings', INTERVAL '90 days');

-- Continuous aggregates: hourly and daily rollups, retained indefinitely
CREATE MATERIALIZED VIEW sensor_readings_hourly
WITH (timescaledb.continuous) AS
SELECT
    device_id,
    time_bucket('1 hour', event_time) AS bucket,
    avg(value_numeric)     AS avg_value,
    min(value_numeric)     AS min_value,
    max(value_numeric)     AS max_value,
    count(*)                AS sample_count
FROM sensor_readings
GROUP BY device_id, bucket;

SELECT add_continuous_aggregate_policy('sensor_readings_hourly',
    start_offset => INTERVAL '3 hours',
    end_offset   => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');

CREATE MATERIALIZED VIEW sensor_readings_daily
WITH (timescaledb.continuous) AS
SELECT
    device_id,
    time_bucket('1 day', event_time) AS bucket,
    avg(value_numeric)     AS avg_value,
    min(value_numeric)     AS min_value,
    max(value_numeric)     AS max_value,
    count(*)                AS sample_count
FROM sensor_readings
GROUP BY device_id, bucket;

SELECT add_continuous_aggregate_policy('sensor_readings_daily',
    start_offset => INTERVAL '3 days',
    end_offset   => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 day');

-- =====================================================================
-- 3. CURRENT-STATE SNAPSHOT (fast live reads for the twin UI/API)
-- =====================================================================

CREATE TABLE device_current_state (
    device_id       UUID PRIMARY KEY REFERENCES devices(device_id) ON DELETE CASCADE,
    last_event_time TIMESTAMPTZ NOT NULL,
    last_value_numeric DOUBLE PRECISION,
    last_value_bool BOOLEAN,
    last_value_text TEXT,
    last_value_json JSONB,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Upsert pattern (run by the sync-ingestion service after each incoming batch):
--
-- INSERT INTO device_current_state (device_id, last_event_time, last_value_numeric, updated_at)
-- VALUES ($1, $2, $3, now())
-- ON CONFLICT (device_id) DO UPDATE
--   SET last_event_time = EXCLUDED.last_event_time,
--       last_value_numeric = EXCLUDED.last_value_numeric,
--       updated_at = now()
--   WHERE EXCLUDED.last_event_time > device_current_state.last_event_time;
--       -- guards against a delayed/out-of-order edge batch overwriting newer data

-- =====================================================================
-- 4. DISCRETE EVENTS (long-term log)
-- =====================================================================

CREATE TABLE device_events (
    event_id        BIGSERIAL,
    device_id       UUID NOT NULL,
    event_time      TIMESTAMPTZ NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB,
    dedup_key       TEXT,
    PRIMARY KEY (event_id, event_time)
);

SELECT create_hypertable('device_events', 'event_time', chunk_time_interval => INTERVAL '7 days');
CREATE INDEX idx_device_events_device_time ON device_events(device_id, event_time DESC);
CREATE UNIQUE INDEX uidx_device_events_dedup
    ON device_events (device_id, event_time, COALESCE(dedup_key, ''));

-- =====================================================================
-- 5. EDGE SYNC RECEIPT TRACKING
-- =====================================================================
-- Server-side record of each sync batch received, for auditing,
-- debugging gaps, and telling an edge node "yes, I have everything
-- up to X" so its local buffer can safely prune synced rows.

CREATE TABLE sync_batches (
    sync_batch_id   UUID PRIMARY KEY,          -- same id the edge generated
    edge_node_id    UUID NOT NULL REFERENCES edge_nodes(edge_node_id),
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    rows_readings   INT DEFAULT 0,
    rows_events     INT DEFAULT 0,
    max_event_time  TIMESTAMPTZ,               -- latest event_time contained in this batch
    status          TEXT NOT NULL DEFAULT 'received'  -- 'received','processed','failed'
);

CREATE INDEX idx_sync_batches_edge_node ON sync_batches(edge_node_id, received_at DESC);

-- Checkpoint per edge node: the high-water mark the edge can trust is durable in cloud
CREATE TABLE sync_checkpoints (
    edge_node_id    UUID PRIMARY KEY REFERENCES edge_nodes(edge_node_id) ON DELETE CASCADE,
    last_synced_event_time TIMESTAMPTZ NOT NULL,
    last_sync_batch_id     UUID,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- =====================================================================
-- 6. INGESTION QUERY PATTERN (reference, not DDL)
-- =====================================================================
-- When a batch arrives from an edge node:
--
-- INSERT INTO sensor_readings (device_id, event_time, value_numeric, dedup_key, source_edge_node)
-- SELECT * FROM unnest($1::uuid[], $2::timestamptz[], $3::float8[], $4::text[], $5::uuid[])
-- ON CONFLICT (device_id, event_time, COALESCE(dedup_key, '')) DO NOTHING;
--
-- Then update device_current_state per device (see upsert pattern above),
-- then record the batch in sync_batches, then update sync_checkpoints.
-- All of this should run in a single transaction per batch.
