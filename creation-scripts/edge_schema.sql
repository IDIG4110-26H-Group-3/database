-- =====================================================================
-- SMART HOUSE DIGITAL TWIN — EDGE LAYER SCHEMA
-- Runs on a local hub (Raspberry Pi / NUC / home server) — Postgres
-- (lightweight TimescaleDB optional; plain Postgres partitioning works
--  fine at this scale since edge data volume/retention is small)
-- =====================================================================
-- Responsibilities of the edge layer:
--   - Ingest raw sensor data fast, even if cloud is unreachable
--   - Keep only a short rolling window of raw data (hours/days)
--   - Maintain live "current state" for local automation decisions
--   - Queue data for upload to cloud, track what's been synced
--   - Be disposable: this DB can be wiped/rebuilt; cloud is the system
--     of record for history
-- =====================================================================

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
-- Optional: CREATE EXTENSION IF NOT EXISTS timescaledb;

-- =====================================================================
-- 1. LOCAL DEVICE REGISTRY (cached copy, not the source of truth)
-- =====================================================================
-- The cloud is the source of truth for device metadata. This is a thin
-- local cache so the edge can validate incoming readings without a
-- round-trip to the cloud. Synced down periodically (cloud -> edge).

CREATE TABLE devices_cache (
    device_id       UUID PRIMARY KEY,         -- same UUID as cloud `devices.device_id`
    sensor_type     TEXT NOT NULL,
    external_id     TEXT NOT NULL,
    room_name       TEXT,
    is_active       BOOLEAN NOT NULL DEFAULT true,
    cached_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- =====================================================================
-- 2. RAW READINGS BUFFER (short retention, append-only)
-- =====================================================================
-- High-frequency raw data lives here briefly. This table is the
-- "working set" for local automation (e.g. "turn on fan if humidity
-- > 70%") and the staging area for upload to cloud.

CREATE TABLE sensor_readings_buffer (
    reading_id      BIGSERIAL PRIMARY KEY,
    device_id       UUID NOT NULL REFERENCES devices_cache(device_id),
    event_time      TIMESTAMPTZ NOT NULL,
    value_numeric   DOUBLE PRECISION,
    value_bool      BOOLEAN,
    value_text      TEXT,
    value_json      JSONB,
    quality         SMALLINT DEFAULT 100,
    dedup_key       TEXT,                     -- device-generated sequence/id, carried through to cloud
    synced          BOOLEAN NOT NULL DEFAULT false,  -- has this row been uploaded?
    synced_at       TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX uidx_readings_buffer_dedup
    ON sensor_readings_buffer (device_id, event_time, COALESCE(dedup_key, ''));

-- Fast lookup for "what hasn't been synced yet" — this is the main
-- query the sync worker runs continuously.
CREATE INDEX idx_readings_buffer_unsynced
    ON sensor_readings_buffer (synced, event_time)
    WHERE synced = false;

CREATE INDEX idx_readings_buffer_device_time
    ON sensor_readings_buffer (device_id, event_time DESC);

-- =====================================================================
-- 3. LOCAL CURRENT STATE (for automation — zero cloud dependency)
-- =====================================================================
-- Local automation rules must work even with the internet down, so
-- this table lives entirely at the edge and is never synced itself
-- (only the raw readings that produced it are).

CREATE TABLE device_current_state_local (
    device_id       UUID PRIMARY KEY REFERENCES devices_cache(device_id),
    last_event_time TIMESTAMPTZ NOT NULL,
    last_value_numeric DOUBLE PRECISION,
    last_value_bool BOOLEAN,
    last_value_text TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Upsert pattern (run by the local ingestion process on every reading):
--
-- INSERT INTO device_current_state_local (device_id, last_event_time, last_value_numeric, updated_at)
-- VALUES ($1, $2, $3, now())
-- ON CONFLICT (device_id) DO UPDATE
--   SET last_event_time = EXCLUDED.last_event_time,
--       last_value_numeric = EXCLUDED.last_value_numeric,
--       updated_at = now()
--   WHERE EXCLUDED.last_event_time > device_current_state_local.last_event_time;

-- =====================================================================
-- 4. LOCAL EVENTS (threshold crossings, anomalies, offline detection)
-- =====================================================================
-- Discrete events generated locally (e.g. "door opened", "temp exceeded
-- threshold"). Queued for sync like raw readings.

CREATE TABLE device_events_buffer (
    event_id        BIGSERIAL PRIMARY KEY,
    device_id       UUID NOT NULL REFERENCES devices_cache(device_id),
    event_time      TIMESTAMPTZ NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB,
    synced          BOOLEAN NOT NULL DEFAULT false,
    synced_at       TIMESTAMPTZ
);

CREATE INDEX idx_events_buffer_unsynced
    ON device_events_buffer (synced, event_time)
    WHERE synced = false;

-- =====================================================================
-- 5. SYNC STATE / OUTBOX BOOKKEEPING
-- =====================================================================
-- Tracks this edge node's own identity and sync progress. Used by the
-- upload worker to report health back to the cloud and resume cleanly
-- after a connectivity gap.

CREATE TABLE edge_identity (
    edge_node_id    UUID PRIMARY KEY,         -- matches cloud `edge_nodes.edge_node_id`
    house_id        UUID NOT NULL,
    registered_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE sync_log (
    sync_batch_id   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ,
    rows_readings   INT DEFAULT 0,
    rows_events     INT DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'in_progress' -- 'in_progress','success','failed'
);

-- =====================================================================
-- 6. LOCAL RETENTION
-- =====================================================================
-- Only need enough raw history for local automation + a safety buffer
-- in case sync is delayed. Run this periodically (cron / pg_cron):
--
-- DELETE FROM sensor_readings_buffer
--   WHERE synced = true AND event_time < now() - INTERVAL '48 hours';
--
-- DELETE FROM device_events_buffer
--   WHERE synced = true AND event_time < now() - INTERVAL '7 days';
--
-- Never delete unsynced rows regardless of age — that's data loss.
-- Alert instead if unsynced backlog grows past a sane threshold
-- (e.g. edge has been offline for days).

-- =====================================================================
-- 7. SYNC WORKER QUERY PATTERNS (reference, not DDL)
-- =====================================================================
-- Pull next batch to upload:
--   SELECT * FROM sensor_readings_buffer
--   WHERE synced = false ORDER BY event_time LIMIT 1000;
--
-- After successful upload + cloud ack, mark synced:
--   UPDATE sensor_readings_buffer SET synced = true, synced_at = now()
--   WHERE reading_id = ANY($1::bigint[]);
--
-- The dedup_key + unique index above means even if the same batch is
-- uploaded twice (e.g. ack was lost), the cloud-side upsert will not
-- double-count it.
