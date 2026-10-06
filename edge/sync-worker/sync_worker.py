#!/usr/bin/env python3
"""Edge -> cloud sync worker (outbox pattern).

Implements the sync flow sketched in sections 5-7 of
creation-scripts/edge_schema.sql. Every cycle:

  1. Pull up to BATCH_SIZE unsynced readings + events (oldest first).
  2. Open a sync_log row ('in_progress') and POST the batch to the cloud
     ingestion API (POST /v1/sync) with X-Edge-Id / X-Api-Key auth.
  3. Only after the cloud acknowledges (HTTP 200) mark the rows synced.
  4. The pruner later deletes synced rows that age out of the retention window.

Delivery is at-least-once: if an ack is lost the batch is re-sent, and the
cloud's dedup unique indexes (ON CONFLICT DO NOTHING) make the re-upload a
no-op, so data is never double-counted. Unsynced rows are never touched.
"""

import json
import logging
import os
import time
import uuid

import psycopg2
from psycopg2.extras import RealDictCursor

import cloud_client
from db import StopSignal, connect, edge_config, setup_logging

LOG = logging.getLogger("sync-worker")

READINGS_SQL = """
SELECT reading_id, device_id, event_time, value_numeric, value_bool,
       value_text, value_json, quality, dedup_key
FROM sensor_readings_buffer
WHERE NOT synced
ORDER BY event_time, reading_id
LIMIT %s
"""

EVENTS_SQL = """
SELECT event_id, device_id, event_time, event_type, payload
FROM device_events_buffer
WHERE NOT synced
ORDER BY event_time, event_id
LIMIT %s
"""


def require_env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"required environment variable {name} is not set")
    return value


class SyncWorker:
    def __init__(self, stop):
        self.stop = stop
        self.edge_node_id = require_env("EDGE_NODE_ID")
        self.api_key = require_env("EDGE_API_KEY")
        self.cloud = cloud_client.CloudClient(
            os.environ.get("CLOUD_URL", "http://localhost:8080"),
            self.edge_node_id, self.api_key)
        self.batch_size = int(os.environ.get("BATCH_SIZE", "1000"))
        self.sync_interval = float(os.environ.get("SYNC_INTERVAL_SECONDS", "10"))
        self.config_refresh_seconds = float(os.environ.get("CONFIG_REFRESH_SECONDS", "300"))
        self.base_backoff = float(os.environ.get("BACKOFF_BASE_SECONDS", "5"))
        self.max_backoff = float(os.environ.get("BACKOFF_MAX_SECONDS", "60"))
        self.conn = None
        self._next_config_refresh = 0.0  # refresh immediately on startup

    # ------------------------------------------------------------ edge db
    def db(self):
        if self.conn is None or self.conn.closed:
            self.conn = connect(edge_config())
        return self.conn

    def drop_db(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

    # ------------------------------------------------- cloud -> edge pull
    def refresh_config(self):
        """Pull the device registry + identity so the edge knows its devices."""
        status, body = self.cloud.get_config()
        if status != 200 or not body.get("ok"):
            raise cloud_client.CloudRejected(f"GET /v1/config -> {status}: {body}")
        devices = body.get("devices") or []
        conn = self.db()
        with conn:
            with conn.cursor() as cur:
                for device in devices:
                    cur.execute(
                        """
                        INSERT INTO devices_cache
                            (device_id, sensor_type, external_id, room_name,
                             is_active, cached_at)
                        VALUES (%s, %s, %s, %s, %s, now())
                        ON CONFLICT (device_id) DO UPDATE SET
                            sensor_type = EXCLUDED.sensor_type,
                            external_id = EXCLUDED.external_id,
                            room_name   = EXCLUDED.room_name,
                            is_active   = EXCLUDED.is_active,
                            cached_at   = now()
                        """,
                        (device["device_id"], device["sensor_type"],
                         device["external_id"], device.get("room_name"),
                         device.get("is_active", True)),
                    )
                cur.execute(
                    """
                    INSERT INTO edge_identity (edge_node_id, house_id)
                    VALUES (%s, %s)
                    ON CONFLICT (edge_node_id) DO UPDATE
                        SET house_id = EXCLUDED.house_id
                    """,
                    (body["edge_node_id"], body["house_id"]),
                )
        LOG.info("config refreshed: %d devices for house %r",
                 len(devices), body.get("house_name") or body["house_id"])

    # ------------------------------------------------- edge -> cloud push
    def _pull_batch(self):
        conn = self.db()
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(READINGS_SQL, (self.batch_size,))
                readings = cur.fetchall()
                cur.execute(EVENTS_SQL, (self.batch_size,))
                events = cur.fetchall()
        return readings, events

    def sync_once(self):
        """Push one batch. Returns 'idle', 'synced' or 'full' (keep going)."""
        readings, events = self._pull_batch()
        if not readings and not events:
            # nothing queued: heartbeat so the cloud can see we are alive
            self.cloud.post_heartbeat()
            return "idle"

        batch_id = str(uuid.uuid4())
        event_times = ([r["event_time"] for r in readings]
                       + [e["event_time"] for e in events])
        payload = {
            "sync_batch_id": batch_id,
            "max_event_time": max(event_times).isoformat(),
            "readings": [
                {
                    "device_id": str(r["device_id"]),
                    "event_time": r["event_time"].isoformat(),
                    "value_numeric": r["value_numeric"],
                    "value_bool": r["value_bool"],
                    "value_text": r["value_text"],
                    "value_json": (json.dumps(r["value_json"])
                                   if r["value_json"] is not None else None),
                    "quality": r["quality"],
                    "dedup_key": r["dedup_key"],
                }
                for r in readings
            ],
            "events": [
                {
                    "device_id": str(e["device_id"]),
                    "event_time": e["event_time"].isoformat(),
                    "event_type": e["event_type"],
                    "payload": e["payload"],
                }
                for e in events
            ],
        }

        conn = self.db()
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO sync_log (sync_batch_id, rows_readings,
                                          rows_events, status)
                    VALUES (%s, %s, %s, 'in_progress')
                    """,
                    (batch_id, len(readings), len(events)),
                )

        started = time.monotonic()
        try:
            status, body = self.cloud.post_sync(payload)
        except cloud_client.CloudUnreachable:
            self._finish_batch(batch_id, "failed")
            raise

        if status != 200 or not body.get("ok"):
            self._finish_batch(batch_id, "failed")
            raise cloud_client.CloudRejected(f"POST /v1/sync -> {status}: {body}")

        # cloud acknowledged -> the rows are durable there, mark them synced
        conn = self.db()
        with conn:
            with conn.cursor() as cur:
                if readings:
                    cur.execute(
                        "UPDATE sensor_readings_buffer "
                        "SET synced = true, synced_at = now() "
                        "WHERE reading_id = ANY(%s)",
                        ([r["reading_id"] for r in readings],),
                    )
                if events:
                    cur.execute(
                        "UPDATE device_events_buffer "
                        "SET synced = true, synced_at = now() "
                        "WHERE event_id = ANY(%s)",
                        ([e["event_id"] for e in events],),
                    )
                cur.execute(
                    """
                    UPDATE sync_log
                    SET completed_at = now(), status = 'success',
                        rows_readings = %s, rows_events = %s
                    WHERE sync_batch_id = %s
                    """,
                    (len(readings), len(events), batch_id),
                )
        LOG.info("sync batch %s: sent %d readings + %d events, cloud inserted "
                 "%s + %s new (%.0f ms)", batch_id, len(readings), len(events),
                 body.get("readings_inserted"), body.get("events_inserted"),
                 (time.monotonic() - started) * 1000)
        full = len(readings) >= self.batch_size or len(events) >= self.batch_size
        return "full" if full else "synced"

    def _finish_batch(self, batch_id, status):
        try:
            conn = self.db()
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE sync_log SET completed_at = now(), status = %s "
                        "WHERE sync_batch_id = %s",
                        (status, batch_id),
                    )
        except psycopg2.Error as exc:
            LOG.error("could not mark sync batch %s as %s: %s",
                      batch_id, status, exc)

    # ------------------------------------------------------------------ loop
    def run(self):
        backoff = self.base_backoff
        while not self.stop.stopped:
            try:
                if time.monotonic() >= self._next_config_refresh:
                    self.refresh_config()
                    self._next_config_refresh = (time.monotonic()
                                                 + self.config_refresh_seconds)
                result = self.sync_once()
                backoff = self.base_backoff
                if result != "full":  # a full batch means: drain immediately
                    self.stop.sleep(self.sync_interval)
            except cloud_client.CloudUnreachable as exc:
                LOG.warning("cloud unreachable: %s -- retrying in %.0fs",
                            exc, backoff)
                self.stop.sleep(backoff)
                backoff = min(backoff * 2, self.max_backoff)
            except cloud_client.CloudRejected as exc:
                LOG.error("cloud rejected the batch: %s -- retrying in %.0fs",
                          exc, backoff)
                self.stop.sleep(backoff)
                backoff = min(backoff * 2, self.max_backoff)
            except psycopg2.Error as exc:
                LOG.error("edge database error: %s -- reconnecting", exc)
                self.drop_db()
                self.stop.sleep(2)
        LOG.info("sync worker stopped")


def main():
    setup_logging("sync-worker")
    SyncWorker(StopSignal()).run()


if __name__ == "__main__":
    main()


