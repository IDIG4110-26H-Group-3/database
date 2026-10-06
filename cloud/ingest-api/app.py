#!/usr/bin/env python3
"""Cloud ingestion API for the Smart House Digital Twin.

Sits next to the cloud TimescaleDB and is the single door through which edge
nodes push data (see section 6 of creation-scripts/cloud_schema.sql).

Endpoints
---------
GET  /healthz       unauthenticated liveness probe (Docker / LB / monitoring)
GET  /v1/config     edge pulls its device registry + identity (cloud -> edge)
POST /v1/heartbeat  liveness ping -> updates edge_nodes.last_seen_at
POST /v1/sync       batched, idempotent upload of readings + events

Authentication
--------------
Every /v1/* call needs two headers:
    X-Edge-Id: <edge_node_id>            (uuid)
    X-Api-Key: <plain api key>
The key is checked as a sha256 hex digest against edge_nodes.api_key_hash.

On startup this API provisions the edge node configured via EDGE_NODE_ID /
EDGE_API_KEY (so a fresh cloud database is immediately usable) and attaches
every not-yet-claimed device to it. More edge nodes can be added later by
inserting rows into edge_nodes with a matching sha256(api_key) hash.
"""

import hashlib
import hmac
import json
import logging
import os
import signal
import threading
import time
import uuid as uuidlib
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg2
import psycopg2.errors
from psycopg2.pool import ThreadedConnectionPool

VERSION = "1.0.0"
LOG = logging.getLogger("ingest-api")


# --------------------------------------------------------------------------- #
# Configuration                                                               #
# --------------------------------------------------------------------------- #
def _int_env(name, default):
    raw = os.environ.get(name, str(default))
    try:
        return int(raw)
    except ValueError:
        raise SystemExit(f"{name} must be an integer, got: {raw!r}")


DB_SETTINGS = dict(
    host=os.environ.get("CLOUD_DB_HOST", "cloud-db"),
    port=_int_env("CLOUD_DB_PORT", 5432),
    dbname=os.environ.get("CLOUD_DB_NAME", "cloud"),
    user=os.environ.get("CLOUD_DB_USER", "postgres"),
    password=os.environ.get("CLOUD_DB_PASSWORD", "postgres"),
    connect_timeout=5,
)

LISTEN_HOST = os.environ.get("LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = _int_env("LISTEN_PORT", 8080)
MAX_BODY_BYTES = _int_env("MAX_BODY_BYTES", 64 * 1024 * 1024)

EDGE_NODE_ID = os.environ.get("EDGE_NODE_ID", "").strip()
EDGE_API_KEY = os.environ.get("EDGE_API_KEY", "").strip()
EDGE_NODE_NAME = os.environ.get("EDGE_NODE_NAME", "edge-hub-1")
HOUSE_NAME = os.environ.get("HOUSE_NAME", "Demo House")

POOL = None  # ThreadedConnectionPool, opened in main()


def sha256_hex(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _json_text(value):
    """Normalise a JSON value arriving over HTTP into JSON text for ::jsonb[]."""
    if value is None:
        return None
    if isinstance(value, str):
        return value  # the edge already serialized it
    return json.dumps(value)


def _columns(items, keys, label):
    """Transpose a list of JSON objects into parallel column arrays for unnest()."""
    if not isinstance(items, list):
        raise ValueError(f"{label} must be a list")
    columns = []
    for key in keys:
        column = []
        for i, item in enumerate(items):
            if not isinstance(item, dict):
                raise ValueError(f"{label}[{i}] must be an object")
            value = item.get(key)
            if key in ("device_id", "event_time", "event_type") and value in (None, ""):
                raise ValueError(f"{label}[{i}].{key} is required")
            column.append(value)
        columns.append(column)
    return columns


def open_pool(retries=60, delay=2.0):
    """Wait for the cloud database (compose healthcheck races), then open a pool."""
    global POOL
    for attempt in range(1, retries + 1):
        try:
            POOL = ThreadedConnectionPool(1, 10, **DB_SETTINGS)
            LOG.info("connected to cloud database %s:%s/%s",
                     DB_SETTINGS["host"], DB_SETTINGS["port"], DB_SETTINGS["dbname"])
            return POOL
        except psycopg2.OperationalError as exc:
            LOG.warning("cloud database not ready (attempt %d/%d): %s",
                        attempt, retries, exc)
            time.sleep(delay)
    raise SystemExit("could not connect to the cloud database; giving up")


def provision_edge_node():
    """Register the configured edge node and claim the demo devices (idempotent)."""
    if not (EDGE_NODE_ID and EDGE_API_KEY):
        LOG.warning("EDGE_NODE_ID / EDGE_API_KEY not set; skipping provisioning "
                    "(the API still serves edge nodes already in edge_nodes)")
        return
    try:
        uuidlib.UUID(EDGE_NODE_ID)
    except ValueError:
        raise SystemExit("EDGE_NODE_ID must be a valid UUID")

    conn = POOL.getconn()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT house_id FROM houses WHERE name = %s", (HOUSE_NAME,))
            row = cur.fetchone()
            if row:
                house_id = row[0]
            else:
                LOG.warning("house %r not found (was cloud_seed.sql applied?); "
                            "creating it", HOUSE_NAME)
                cur.execute("INSERT INTO houses (name) VALUES (%s) RETURNING house_id",
                            (HOUSE_NAME,))
                house_id = cur.fetchone()[0]

            cur.execute(
                """
                INSERT INTO edge_nodes (edge_node_id, house_id, name, api_key_hash,
                                        software_version, last_seen_at)
                VALUES (%s, %s, %s, %s, %s, now())
                ON CONFLICT (edge_node_id) DO UPDATE SET
                    house_id         = EXCLUDED.house_id,
                    name             = EXCLUDED.name,
                    api_key_hash     = EXCLUDED.api_key_hash,
                    software_version = EXCLUDED.software_version
                """,
                (EDGE_NODE_ID, house_id, EDGE_NODE_NAME,
                 sha256_hex(EDGE_API_KEY), VERSION),
            )
            # single-edge convenience: claim devices that belong to no edge yet
            cur.execute("UPDATE devices SET edge_node_id = %s WHERE edge_node_id IS NULL",
                        (EDGE_NODE_ID,))
            LOG.info("provisioned edge node %s (%r) in house %r",
                     EDGE_NODE_ID, EDGE_NODE_NAME, HOUSE_NAME)
    finally:
        POOL.putconn(conn)


def authenticate(headers):
    """Return the edge_node_id if X-Edge-Id / X-Api-Key are valid, else None."""
    edge_id = (headers.get("X-Edge-Id") or "").strip()
    api_key = (headers.get("X-Api-Key") or "").strip()
    if not edge_id or not api_key:
        return None
    try:
        uuidlib.UUID(edge_id)
    except ValueError:
        return None

    conn = POOL.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT api_key_hash FROM edge_nodes WHERE edge_node_id = %s",
                        (edge_id,))
            row = cur.fetchone()
    finally:
        POOL.putconn(conn)

    if row and hmac.compare_digest(row[0], sha256_hex(api_key)):
        return edge_id
    return None


# --------------------------------------------------------------------------- #
# Ingestion SQL — one transaction per batch (see cloud_schema.sql section 6)  #
# --------------------------------------------------------------------------- #
SQL_INSERT_BATCH = """
INSERT INTO sync_batches (sync_batch_id, edge_node_id, rows_readings,
                          rows_events, max_event_time, status)
VALUES (%s, %s, %s, %s, %s, 'received')
"""

SQL_INSERT_READINGS = """
WITH ins AS (
    INSERT INTO sensor_readings
        (device_id, event_time, value_numeric, value_bool, value_text,
         value_json, quality, source_edge_node, dedup_key)
    SELECT * FROM unnest(
        %s::uuid[], %s::timestamptz[], %s::float8[], %s::boolean[],
        %s::text[], %s::jsonb[], %s::smallint[], %s::uuid[], %s::text[])
    ON CONFLICT DO NOTHING
    RETURNING device_id
)
SELECT count(*) FROM ins
"""

SQL_INSERT_EVENTS = """
WITH ins AS (
    INSERT INTO device_events (device_id, event_time, event_type, payload, dedup_key)
    SELECT * FROM unnest(
        %s::uuid[], %s::timestamptz[], %s::text[], %s::jsonb[], %s::text[])
    ON CONFLICT DO NOTHING
    RETURNING device_id
)
SELECT count(*) FROM ins
"""

SQL_UPSERT_CURRENT_STATE = """
WITH latest AS (
    SELECT DISTINCT ON (device_id)
           device_id, event_time, value_numeric, value_bool, value_text, value_json
    FROM unnest(%s::uuid[], %s::timestamptz[], %s::float8[], %s::boolean[],
                %s::text[], %s::jsonb[])
         AS u(device_id, event_time, value_numeric, value_bool,
              value_text, value_json)
    ORDER BY device_id, event_time DESC
)
INSERT INTO device_current_state
    (device_id, last_event_time, last_value_numeric, last_value_bool,
     last_value_text, last_value_json, updated_at)
SELECT device_id, event_time, value_numeric, value_bool, value_text, value_json, now()
FROM latest
ON CONFLICT (device_id) DO UPDATE SET
    last_event_time    = EXCLUDED.last_event_time,
    last_value_numeric = EXCLUDED.last_value_numeric,
    last_value_bool    = EXCLUDED.last_value_bool,
    last_value_text    = EXCLUDED.last_value_text,
    last_value_json    = EXCLUDED.last_value_json,
    updated_at         = now()
WHERE EXCLUDED.last_event_time > device_current_state.last_event_time
"""

SQL_UPSERT_CHECKPOINT = """
INSERT INTO sync_checkpoints (edge_node_id, last_synced_event_time,
                              last_sync_batch_id, updated_at)
VALUES (%s, %s, %s, now())
ON CONFLICT (edge_node_id) DO UPDATE SET
    last_synced_event_time = GREATEST(sync_checkpoints.last_synced_event_time,
                                      EXCLUDED.last_synced_event_time),
    last_sync_batch_id     = EXCLUDED.last_sync_batch_id,
    updated_at             = now()
"""

SQL_TOUCH_EDGE_NODE = """
UPDATE edge_nodes SET last_sync_at = now(), last_seen_at = now()
WHERE edge_node_id = %s
"""

SQL_HEARTBEAT = "UPDATE edge_nodes SET last_seen_at = now() WHERE edge_node_id = %s"
SQL_BATCH_DONE = "UPDATE sync_batches SET status = 'processed' WHERE sync_batch_id = %s"


class IngestHandler(BaseHTTPRequestHandler):
    server_version = "SmarthouseIngest/" + VERSION
    protocol_version = "HTTP/1.1"  # keep-alive; every reply carries Content-Length

    def log_message(self, fmt, *args):
        LOG.debug("http %s %s", self.client_address[0], fmt % args)

    # ------------------------------------------------------------- plumbing
    def _send_json(self, status, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            raise ValueError("request body is empty")
        if length > MAX_BODY_BYTES:
            raise ValueError(f"request body too large ({length} bytes)")
        return json.loads(self.rfile.read(length).decode("utf-8"))

    # -------------------------------------------------------------- routing
    def do_GET(self):
        if self.path == "/healthz":
            self._send_json(200, {"status": "ok", "version": VERSION})
            return
        edge_id = authenticate(self.headers)
        if edge_id is None:
            self._send_json(401, {"error": "missing or invalid X-Edge-Id / X-Api-Key"})
            return
        if self.path == "/v1/config":
            self._handle_config(edge_id)
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        edge_id = authenticate(self.headers)
        if edge_id is None:
            self._send_json(401, {"error": "missing or invalid X-Edge-Id / X-Api-Key"})
            return
        try:
            if self.path == "/v1/sync":
                self._handle_sync(edge_id)
            elif self.path == "/v1/heartbeat":
                self._handle_heartbeat(edge_id)
            else:
                self._send_json(404, {"error": "not found"})
        except (ValueError, KeyError) as exc:
            self._send_json(400, {"error": f"bad request: {exc}"})
        except psycopg2.errors.ForeignKeyViolation as exc:
            self._send_json(422, {"error": "unknown device_id in batch "
                                           "(register the device in the cloud first)",
                                  "detail": exc.diag.message_detail})
        except psycopg2.Error as exc:
            LOG.exception("database error while handling %s", self.path)
            self._send_json(500, {"error": f"database error: {exc}"})

    # ------------------------------------------------------------- handlers
    def _handle_config(self, edge_id):
        conn = POOL.getconn()
        try:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT house_id, name FROM edge_nodes "
                            "WHERE edge_node_id = %s", (edge_id,))
                node = cur.fetchone()
                cur.execute(
                    """
                    SELECT d.device_id, st.name AS sensor_type, d.external_id,
                           r.name AS room_name, d.is_active
                    FROM devices d
                    JOIN sensor_types st ON st.sensor_type_id = d.sensor_type_id
                    LEFT JOIN rooms r ON r.room_id = d.room_id
                    WHERE d.edge_node_id = %s
                    ORDER BY d.external_id
                    """,
                    (edge_id,),
                )
                devices = [
                    {"device_id": str(row[0]), "sensor_type": row[1],
                     "external_id": row[2], "room_name": row[3], "is_active": row[4]}
                    for row in cur.fetchall()
                ]
        finally:
            POOL.putconn(conn)
        LOG.info("config served to %s: %d devices", edge_id, len(devices))
        self._send_json(200, {"ok": True, "edge_node_id": edge_id,
                              "house_id": str(node[0]), "house_name": node[1],
                              "devices": devices})

    def _handle_heartbeat(self, edge_id):
        conn = POOL.getconn()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(SQL_HEARTBEAT, (edge_id,))
                seen = cur.rowcount == 1
        finally:
            POOL.putconn(conn)
        self._send_json(200, {"ok": True, "seen": seen})

    def _handle_sync(self, edge_id):
        body = self._read_json()
        batch_id = (body.get("sync_batch_id") or "").strip()
        try:
            uuidlib.UUID(batch_id)
        except ValueError:
            raise ValueError("sync_batch_id must be a UUID") from None

        readings = body.get("readings") or []
        events = body.get("events") or []
        max_event_time = body.get("max_event_time")
        if max_event_time is not None:
            try:
                datetime.fromisoformat(max_event_time)
            except (ValueError, TypeError):
                raise ValueError("max_event_time must be an ISO-8601 timestamp") from None

        # transpose the JSON arrays into parallel column arrays for unnest()
        r = _columns(readings, ("device_id", "event_time", "value_numeric",
                                "value_bool", "value_text", "value_json",
                                "quality", "dedup_key"), "readings")
        e = _columns(events, ("device_id", "event_time", "event_type",
                              "payload", "dedup_key"), "events")
        r[5] = [_json_text(v) for v in r[5]]   # value_json
        e[3] = [_json_text(v) for v in e[3]]   # payload

        reading_arrays = (r[0], r[1], r[2], r[3], r[4], r[5], r[6],
                          [edge_id] * len(readings), r[7])
        event_arrays = (e[0], e[1], e[2], e[3], e[4])

        conn = POOL.getconn()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(SQL_INSERT_BATCH, (batch_id, edge_id, len(readings),
                                               len(events), max_event_time))
                cur.execute(SQL_INSERT_READINGS, reading_arrays)
                readings_inserted = cur.fetchone()[0]
                cur.execute(SQL_INSERT_EVENTS, event_arrays)
                events_inserted = cur.fetchone()[0]
                if readings:
                    cur.execute(SQL_UPSERT_CURRENT_STATE, reading_arrays[:6])
                if max_event_time:
                    cur.execute(SQL_UPSERT_CHECKPOINT,
                                (edge_id, max_event_time, batch_id))
                cur.execute(SQL_TOUCH_EDGE_NODE, (edge_id,))
                cur.execute(SQL_BATCH_DONE, (batch_id,))
        finally:
            POOL.putconn(conn)

        LOG.info("sync batch %s from %s: %d readings (%d new), %d events (%d new)",
                 batch_id, edge_id, len(readings), readings_inserted,
                 len(events), events_inserted)
        self._send_json(200, {"ok": True, "sync_batch_id": batch_id,
                              "readings_inserted": readings_inserted,
                              "events_inserted": events_inserted})



def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
    open_pool()
    provision_edge_node()

    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), IngestHandler)
    server.daemon_threads = True
    LOG.info("ingest api v%s listening on http://%s:%d "
             "(endpoints: /healthz, /v1/config, /v1/heartbeat, /v1/sync)",
             VERSION, LISTEN_HOST, LISTEN_PORT)

    thread = threading.Thread(target=server.serve_forever,
                              kwargs={"poll_interval": 0.5}, daemon=True)
    thread.start()

    stop = threading.Event()

    def _shutdown(signum, _frame):
        LOG.info("signal %d received, shutting down", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    stop.wait()

    server.shutdown()
    server.server_close()
    POOL.closeall()
    LOG.info("ingest api stopped")


if __name__ == "__main__":
    main()

