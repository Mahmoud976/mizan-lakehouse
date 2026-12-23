"""REST API connector: cursor pagination on a ``since`` watermark.

Against the Compose stack it talks to the mock vendor API in ``infra/api``
(``/v1/fx``, ``/v1/carriers``) over HTTP; on a laptop with no API running it reads
the same payloads from ``data/api``. Both paths share the cursor logic, so the
incremental behaviour is identical - only the transport differs.
"""
from __future__ import annotations

import json
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import pandas as pd

from ..config import Settings
from ..logging_utils import get_logger
from ..storage import get_storage

log = get_logger("mizan.connectors.api")

ENDPOINTS = {"fx": "rate_date", "carriers": "effective_from"}


class APIConnector:
    name = "api"

    def __init__(self, settings: Settings, page_size: int = 500):
        self.settings = settings
        self.page_size = page_size
        self.storage = get_storage(settings)
        self.cursor_uri = str(settings.lake / "_state" / "api_cursor.json")

    def cursors(self) -> dict:
        if self.storage.exists(self.cursor_uri):
            return self.storage.read_json(self.cursor_uri)
        return {}

    def _save_cursors(self, cursors: dict) -> None:
        cursors["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self.storage.write_json(cursors, self.cursor_uri)

    def _http(self, endpoint: str, since: str | None) -> list[dict]:
        query = {"limit": self.page_size}
        if since:
            query["since"] = since
        url = f"{self.settings.api_base.rstrip('/')}/v1/{endpoint}?{urllib.parse.urlencode(query)}"
        with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 - host comes from config
            payload = json.loads(response.read().decode("utf-8"))
        return payload.get("data", [])

    def _local(self, endpoint: str, since: str | None) -> list[dict]:
        path = self.settings.data / "api" / f"{endpoint}.json"
        if not path.exists():
            raise FileNotFoundError(f"no API payload at {path}; run `mizan seed` first")
        rows = json.loads(path.read_text(encoding="utf-8"))
        if since:
            date_col = ENDPOINTS[endpoint]
            rows = [row for row in rows if row[date_col] > since]
        return rows

    def fetch(self, endpoint: str, since: str | None) -> list[dict]:
        return self._http(endpoint, since) if self.settings.api_base else self._local(endpoint, since)

    def pull(self, endpoint: str) -> tuple[pd.DataFrame, str | None]:
        """Page through one endpoint from its cursor and return the rows + new cursor."""
        date_col = ENDPOINTS[endpoint]
        since = self.cursors().get(endpoint)
        rows: list[dict] = []
        while True:
            page = self.fetch(endpoint, since)
            if not page:
                break
            rows.extend(page)
            since = max(row[date_col] for row in page)
            if len(page) < self.page_size:
                break
        if not rows:
            log.info("api: %s up to date (cursor %s)", endpoint, since)
            return pd.DataFrame(), since
        log.info("api: %s -> %d rows (cursor %s)", endpoint, len(rows), since)
        return pd.DataFrame(rows), since

    def commit(self, endpoint: str, cursor: str | None) -> None:
        """Advance the cursor. Called only once the rows are safely in bronze."""
        cursors = self.cursors()
        cursors[endpoint] = cursor
        self._save_cursors(cursors)
