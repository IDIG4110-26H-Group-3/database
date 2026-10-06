"""Small stdlib-only HTTP client for the cloud ingestion API."""

import json
import logging
import os
import urllib.error
import urllib.request

LOG = logging.getLogger("edge.cloud-client")


class CloudUnreachable(Exception):
    """Network-level failure (DNS, connection refused, timeout, ...)."""


class CloudRejected(Exception):
    """The cloud answered but refused the request (non-2xx or bad body)."""


def _decode(raw):
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {"error": raw[:500].decode("utf-8", "replace")}


class CloudClient:
    """Talks to ingest-api with X-Edge-Id / X-Api-Key auth headers."""

    def __init__(self, base_url=None, edge_node_id=None, api_key=None):
        self.base_url = (base_url or os.environ.get("CLOUD_URL", "http://localhost:8080")).rstrip("/")
        self.edge_node_id = edge_node_id or os.environ.get("EDGE_NODE_ID", "")
        self.api_key = api_key or os.environ.get("EDGE_API_KEY", "")
        self.timeout = float(os.environ.get("CLOUD_TIMEOUT_SECONDS", "30"))

    def _request(self, method, path, payload=None):
        url = self.base_url + path
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        request = urllib.request.Request(url, data=data, method=method, headers={
            "Content-Type": "application/json",
            "X-Edge-Id": self.edge_node_id,
            "X-Api-Key": self.api_key,
        })
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as resp:
                return resp.status, _decode(resp.read())
        except urllib.error.HTTPError as exc:  # subclass of URLError: keep first
            return exc.code, _decode(exc.read())
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise CloudUnreachable(str(exc)) from exc

    def get_config(self):
        return self._request("GET", "/v1/config")

    def post_sync(self, batch):
        return self._request("POST", "/v1/sync", batch)

    def post_heartbeat(self):
        return self._request("POST", "/v1/heartbeat",
                             {"edge_node_id": self.edge_node_id})
