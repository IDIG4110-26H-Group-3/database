#!/usr/bin/env python3
"""Edge retention pruner — removes old data from the edge once it is safe.

Implements the retention policy from section 6 of
creation-scripts/edge_schema.sql:

    DELETE FROM sensor_readings_buffer
      WHERE synced = true AND event_time < now() - INTERVAL '48 hours';
    DELETE FROM device_events_buffer
      WHERE synced = true AND event_time < now() - INTERVAL '7 days';

The golden rule: rows the cloud has NOT acknowledged are never deleted, no
matter how old they are -- deleting them would be data loss. If the unsynced
backlog grows beyond BACKLOG_ALERT_THRESHOLD (e.g. the edge was offline for
days), a warning is logged instead.

Retention windows are configurable via READINGS_RETENTION_MINUTES and
EVENTS_RETENTION_MINUTES (defaults: 48h / 7d as in the schema comments).
"""

import logging
import os

import psycopg2

from db import StopSignal, connect, edge_config, setup_logging

LOG = logging.getLogger("pruner")

READINGS_RETENTION_MINUTES = int(os.environ.get("READINGS_RETENTION_MINUTES", "2880"))
EVENTS_RETENTION_MINUTES = int(os.environ.get("EVENTS_RETENTION_MINUTES", "10080"))
SYNC_LOG_RETENTION_DAYS = int(os.environ.get("SYNC_LOG_RETENTION_DAYS", "30"))
PRUNE_INTERVAL_SECONDS = float(os.environ.get("PRUNE_INTERVAL_SECONDS", "60"))
BACKLOG_ALERT_THRESHOLD = int(os.environ.get("BACKLOG_ALERT_THRESHOLD", "10000"))

# the `synced = true` guard is what makes this safe: unsynced rows are kept
DELETE_READINGS = """
DELETE FROM sensor_readings_buffer
WHERE synced = true
  AND event_time < now() - make_interval(mins => %s)
"""
DELETE_EVENTS = """
DELETE FROM device_events_buffer
WHERE synced = true
  AND event_time < now() - make_interval(mins => %s)
"""
DELETE_SYNC_LOG = """
DELETE FROM sync_log
WHERE status IN ('success', 'failed')
  AND started_at < now() - make_interval(days => %s)
"""
BACKLOG_READINGS = "SELECT count(*) FROM sensor_readings_buffer WHERE NOT synced"
BACKLOG_EVENTS = "SELECT count(*) FROM device_events_buffer WHERE NOT synced"


def prune(conn):
    deleted = {}
    backlog = {}
    with conn:
        with conn.cursor() as cur:
            cur.execute(DELETE_READINGS, (READINGS_RETENTION_MINUTES,))
            deleted["readings"] = cur.rowcount
            cur.execute(DELETE_EVENTS, (EVENTS_RETENTION_MINUTES,))
            deleted["events"] = cur.rowcount
            cur.execute(DELETE_SYNC_LOG, (SYNC_LOG_RETENTION_DAYS,))
            deleted["sync_log"] = cur.rowcount
            cur.execute(BACKLOG_READINGS)
            backlog["readings"] = cur.fetchone()[0]
            cur.execute(BACKLOG_EVENTS)
            backlog["events"] = cur.fetchone()[0]
    return deleted, backlog


def main():
    setup_logging("pruner")
    stop = StopSignal()
    LOG.info("retention: synced readings older than %d min, synced events older "
             "than %d min, sync_log older than %d days; checking every %.0fs",
             READINGS_RETENTION_MINUTES, EVENTS_RETENTION_MINUTES,
             SYNC_LOG_RETENTION_DAYS, PRUNE_INTERVAL_SECONDS)
    conn = None
    while not stop.stopped:
        try:
            if conn is None or conn.closed:
                conn = connect(edge_config())
            deleted, backlog = prune(conn)
            backlog_total = backlog["readings"] + backlog["events"]
            if backlog_total > BACKLOG_ALERT_THRESHOLD:
                LOG.warning("unsynced backlog is %d rows (> %d) -- has the edge "
                            "been offline? Unsynced rows are kept, never deleted.",
                            backlog_total, BACKLOG_ALERT_THRESHOLD)
            LOG.info("pruned %d readings, %d events, %d sync_log rows; "
                     "unsynced backlog: %d readings, %d events",
                     deleted["readings"], deleted["events"], deleted["sync_log"],
                     backlog["readings"], backlog["events"])
        except psycopg2.Error as exc:
            LOG.error("edge database error: %s -- reconnecting", exc)
            try:
                if conn is not None:
                    conn.close()
            except Exception:
                pass
            conn = None
        stop.sleep(PRUNE_INTERVAL_SECONDS)
    LOG.info("pruner stopped")


if __name__ == "__main__":
    main()
