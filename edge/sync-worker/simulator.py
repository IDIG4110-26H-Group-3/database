#!/usr/bin/env python3
"""Demo data generator (edge side).

Pretends to be the house's IoT devices so you can watch the whole pipeline
without real hardware:

    simulator -> edge buffers -> sync worker -> cloud ingest -> pruner

Enable with:    docker compose --profile demo up -d
Disable with:   docker compose stop simulator
"""

import json
import logging
import os
import random
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import RealDictCursor

from db import StopSignal, connect, edge_config, setup_logging

LOG = logging.getLogger("simulator")

TICK_SECONDS = float(os.environ.get("SIMULATOR_INTERVAL_SECONDS", "10"))
STARTUP_TIMEOUT_SECONDS = float(os.environ.get("SIMULATOR_STARTUP_TIMEOUT_SECONDS", "600"))

INSERT_READING = """
INSERT INTO sensor_readings_buffer
    (device_id, event_time, value_numeric, value_bool, quality, dedup_key)
VALUES (%s, %s, %s, %s, 100, %s)
"""
INSERT_EVENT = """
INSERT INTO device_events_buffer (device_id, event_time, event_type, payload)
VALUES (%s, %s, %s, %s)
"""
UPSERT_STATE = """
INSERT INTO device_current_state_local
    (device_id, last_event_time, last_value_numeric, last_value_bool, updated_at)
VALUES (%s, %s, %s, %s, now())
ON CONFLICT (device_id) DO UPDATE SET
    last_event_time    = EXCLUDED.last_event_time,
    last_value_numeric = EXCLUDED.last_value_numeric,
    last_value_bool    = EXCLUDED.last_value_bool,
    updated_at         = now()
WHERE EXCLUDED.last_event_time > device_current_state_local.last_event_time
"""


def clamp(value, lo, hi):
    return max(lo, min(hi, value))


class World:
    """Random-walk state per device so the generated data looks plausible."""

    def __init__(self, devices):
        self.kinds = {}
        self.numeric = {}
        self.warned = set()
        self.seq = 0
        for device in devices:
            kind = (device["sensor_type"] or "").lower()
            self.kinds[device["device_id"]] = kind
            if kind == "temperature":
                self.numeric[device["device_id"]] = random.uniform(19, 24)
            elif kind == "humidity":
                self.numeric[device["device_id"]] = random.uniform(40, 60)

    def next_dedup_key(self):
        self.seq += 1
        return f"sim-{self.seq}"


def wait_for_devices(conn, stop):
    """devices_cache is populated by the sync worker from the cloud registry."""
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while not stop.stopped:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM devices_cache WHERE is_active")
            if cur.fetchone()[0] > 0:
                break
        if time.monotonic() >= deadline:
            raise SystemExit("devices_cache is still empty -- is the cloud reachable "
                             "and the sync worker running? (GET /v1/config fills it)")
        LOG.info("waiting for the sync worker to populate devices_cache ...")
        stop.sleep(5)
    with conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT device_id, sensor_type, external_id, room_name "
                    "FROM devices_cache WHERE is_active")
        return cur.fetchall()


def tick(conn, devices, world):
    now = datetime.now(timezone.utc)
    readings = 0
    events = 0
    with conn:
        with conn.cursor() as cur:
            for device in devices:
                device_id = device["device_id"]
                kind = world.kinds[device_id]
                if kind == "temperature":
                    value = clamp(world.numeric[device_id] + random.gauss(0, 0.3), 18, 26)
                    world.numeric[device_id] = value
                    cur.execute(INSERT_READING, (device_id, now, value, None,
                                                  world.next_dedup_key()))
                    cur.execute(UPSERT_STATE, (device_id, now, value, None))
                    readings += 1
                elif kind == "humidity":
                    value = clamp(world.numeric[device_id] + random.gauss(0, 1.0), 35, 65)
                    world.numeric[device_id] = value
                    cur.execute(INSERT_READING, (device_id, now, value, None,
                                                  world.next_dedup_key()))
                    cur.execute(UPSERT_STATE, (device_id, now, value, None))
                    readings += 1
                elif kind in ("motion", "door"):
                    if random.random() < 0.25:
                        state = random.random() < 0.6
                        if kind == "motion":
                            event_type = "motion_detected" if state else "motion_cleared"
                        else:
                            event_type = "door_opened" if state else "door_closed"
                        payload = json.dumps({"source": "simulator", "value": state})
                        cur.execute(INSERT_READING, (device_id, now, None, state,
                                                      world.next_dedup_key()))
                        cur.execute(INSERT_EVENT, (device_id, now, event_type, payload))
                        cur.execute(UPSERT_STATE, (device_id, now, None, state))
                        readings += 1
                        events += 1
                elif kind not in world.warned:
                    world.warned.add(kind)
                    LOG.warning("no simulator behaviour for sensor_type %r (%s); "
                                "skipping", kind, device["external_id"])
    return readings, events


def main():
    setup_logging("simulator")
    stop = StopSignal()
    conn = connect(edge_config())
    devices = wait_for_devices(conn, stop)
    world = World(devices)
    LOG.info("simulating %d devices every %.0fs", len(devices), TICK_SECONDS)
    while not stop.stopped:
        try:
            readings, events = tick(conn, devices, world)
            LOG.info("generated %d readings, %d events", readings, events)
        except psycopg2.Error as exc:
            LOG.error("edge database error: %s -- reconnecting", exc)
            try:
                conn.close()
            except Exception:
                pass
            conn = connect(edge_config())
        stop.sleep(TICK_SECONDS)
    LOG.info("simulator stopped")


if __name__ == "__main__":
    main()

