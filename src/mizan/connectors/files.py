"""Scheduled file connector: a checksum manifest, so a re-landed file is not re-read.

Files arrive in ``landing/`` named ``<kind>_<period>.csv`` (``returns_2026-11.csv``,
``inventory_2026-11.csv``). The manifest records the SHA-256 of every file already
ingested, so only new or changed files are picked up. That is the file equivalent of
a watermark, and it survives a restart because it lives in the lake, not in memory.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from ..config import Settings
from ..logging_utils import get_logger
from ..storage import get_storage

log = get_logger("mizan.connectors.files")

KINDS = ("returns", "inventory")


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()[:16]


class FileConnector:
    name = "files"

    def __init__(self, settings: Settings):
        self.settings = settings
        self.storage = get_storage(settings)
        self.manifest_uri = str(settings.lake / "_state" / "file_manifest.json")

    def manifest(self) -> dict:
        if self.storage.exists(self.manifest_uri):
            return self.storage.read_json(self.manifest_uri)
        return {}

    def pending(self) -> list[tuple[Path, str]]:
        seen = self.manifest()
        found: list[tuple[Path, str]] = []
        for path in sorted(self.settings.landing.glob("*.csv")):
            kind = next((k for k in KINDS if path.name.startswith(k)), None)
            if kind is None:
                log.warning("files: %s is not a known landing file, skipped", path.name)
                continue
            if seen.get(path.name, {}).get("sha256") != _digest(path):
                found.append((path, kind))
        return found

    def read(self, path: Path) -> pd.DataFrame:
        frame = pd.read_csv(path)
        frame["_source_file"] = path.name
        return frame

    def commit(self, path: Path, rows: int) -> None:
        """Record the file in the manifest. Called only once it is safely in bronze."""
        manifest = self.manifest()
        manifest[path.name] = {
            "sha256": _digest(path),
            "rows": int(rows),
            "ingested_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        self.storage.write_json(manifest, self.manifest_uri)
        log.info("files: ingested %s (%d rows)", path.name, rows)
