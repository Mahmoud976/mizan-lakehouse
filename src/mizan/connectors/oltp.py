"""OLTP database connector: watermark + tombstone incremental extraction.

Two backends share one contract:

* ``postgres`` - the Docker Compose stack. Each table is read with
  ``WHERE updated_at > :watermark ORDER BY updated_at``, so only changed rows move
  and deletes arrive as ``is_deleted = true`` tombstones.
* ``snapshot`` - laptop / CI. The seeded change sets under ``data/deltas/<month>``
  are replayed batch by batch; the state file still advances one batch at a time,
  so the merge logic is exercised exactly as it is against a live database.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from ..config import Settings
from ..logging_utils import get_logger
from ..storage import get_storage

log = get_logger("mizan.connectors.oltp")

TABLES = ["customers", "products", "orders", "order_items", "payments", "shipments"]


class OLTPConnector:
    name = "oltp"

    def __init__(self, settings: Settings):
        self.settings = settings
        self.storage = get_storage(settings)
        self.state_uri = str(settings.lake / "_state" / "oltp_watermark.json")

    def state(self) -> dict:
        if self.storage.exists(self.state_uri):
            return self.storage.read_json(self.state_uri)
        return {"last_batch": None, "last_watermark": None}

    def _save_state(self, batch: str, watermark: str | None) -> None:
        self.storage.write_json(
            {"last_batch": batch, "last_watermark": watermark,
             "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds")},
            self.state_uri,
        )

    def batches(self) -> list[str]:
        root = self.settings.data / "deltas"
        if not root.exists():
            raise FileNotFoundError(f"no seeded change sets at {root}; run `mizan seed` first")
        return sorted(p.name for p in root.iterdir() if p.is_dir())

    def pending(self, mode: str = "next") -> list[str]:
        batches = self.batches()
        last = self.state()["last_batch"]
        if last is None:
            return batches if mode == "all" else batches[:1]
        remaining = [b for b in batches if b > last]
        return remaining if mode == "all" else remaining[:1]

    def read_batch(self, batch: str) -> dict[str, pd.DataFrame]:
        frames: dict[str, pd.DataFrame] = {}
        folder = self.settings.data / "deltas" / batch
        for table in TABLES:
            path = folder / f"{table}.csv"
            if path.exists():
                frames[table] = pd.read_csv(path)
        return frames

    def read_incremental(self, watermark: str | None) -> dict[str, pd.DataFrame]:
        """Postgres backend: same contract, live database."""
        import psycopg  # imported lazily; only the Docker stack needs it

        frames: dict[str, pd.DataFrame] = {}
        with psycopg.connect(self.settings.oltp_dsn) as conn:
            for table in TABLES:
                query = f"SELECT * FROM source.{table}"
                params: tuple = ()
                if watermark:
                    query += " WHERE updated_at > %s"
                    params = (watermark,)
                with conn.cursor() as cur:
                    cur.execute(query + " ORDER BY updated_at", params)
                    columns = [d.name for d in cur.description]
                    frames[table] = pd.DataFrame(cur.fetchall(), columns=columns)
        return frames

    def extract_live(self) -> tuple[str, dict[str, pd.DataFrame]] | None:
        """Postgres backend: one read past the watermark (commit happens after the write)."""
        frames = self.read_incremental(self.state()["last_watermark"])
        if all(not len(frame) for frame in frames.values()):
            log.info("oltp: nothing changed since watermark %s", self.state()["last_watermark"])
            return None
        return datetime.now(timezone.utc).strftime("%Y-%m-%d"), frames

    def commit(self, batch: str, frames: dict[str, pd.DataFrame]) -> None:
        """Advance the watermark. Called only once the batch is safely in bronze."""
        watermark = max(
            (pd.to_datetime(frame["updated_at"]).max() for frame in frames.values() if len(frame)),
            default=None,
        )
        self._save_state(batch, watermark.isoformat() if watermark is not None else None)
