"""Shared helpers for the edge services (sync worker, pruner, simulator)."""

import logging
import os
import signal
import time

import psycopg2

LOG = logging.getLogger("edge.db")


class EdgeDbConfig:
    """Connection settings for the edge database, taken from the environment."""

    def __init__(self):
        self.host = os.environ.get("EDGE_DB_HOST", "edge-db")
        self.port = int(os.environ.get("EDGE_DB_PORT", "5432"))
        self.dbname = os.environ.get("EDGE_DB_NAME", "edge")
        self.user = os.environ.get("EDGE_DB_USER", "postgres")
        self.password = os.environ.get("EDGE_DB_PASSWORD", "postgres")

    def dsn_kwargs(self):
        return dict(host=self.host, port=self.port, dbname=self.dbname,
                    user=self.user, password=self.password, connect_timeout=5)


def edge_config():
    return EdgeDbConfig()


def connect(cfg, retries=30, delay=2.0):
    """Open a connection, retrying until the database is reachable."""
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(**cfg.dsn_kwargs())
            LOG.info("connected to edge database %s:%s/%s",
                     cfg.host, cfg.port, cfg.dbname)
            return conn
        except psycopg2.OperationalError as exc:
            last_error = exc
            LOG.warning("edge database not reachable (attempt %d/%d): %s",
                        attempt, retries, exc)
            time.sleep(delay)
    raise SystemExit(f"could not connect to the edge database: {last_error}")


class StopSignal:
    """Cooperative shutdown flag set by SIGTERM / SIGINT (i.e. docker stop)."""

    def __init__(self):
        self.stopped = False
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, self._handle)

    def _handle(self, signum, _frame):
        LOG.info("received signal %d, shutting down", signum)
        self.stopped = True

    def sleep(self, seconds):
        """Sleep in small increments so shutdown stays responsive."""
        deadline = time.monotonic() + max(0.0, seconds)
        while not self.stopped and time.monotonic() < deadline:
            time.sleep(min(0.5, deadline - time.monotonic()))


def setup_logging(name):
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
    return logging.getLogger(name)
