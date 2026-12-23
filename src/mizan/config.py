"""Runtime configuration.

Everything is driven by environment variables so the same code runs three ways:
  * local DuckDB engine on a laptop or in CI (no Docker),
  * local Spark engine (``local[*]``) for the Spark code path,
  * the Docker Compose stack (Postgres OLTP source, MinIO, Spark cluster, Airflow).
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

#: First and last day of the modelled history (synthetic source data).
HISTORY_START = os.environ.get("MIZAN_HISTORY_START", "2024-12-01")
HISTORY_END = os.environ.get("MIZAN_HISTORY_END", "2026-11-30")

#: Deterministic seed for the synthetic source generator.
SEED = int(os.environ.get("MIZAN_SEED", "42"))


def _path(env: str, default: Path) -> Path:
    value = os.environ.get(env)
    return Path(value).expanduser() if value else default


@dataclass(frozen=True)
class Settings:
    engine: str = os.environ.get("MIZAN_ENGINE", "duckdb")
    storage: str = os.environ.get("MIZAN_STORAGE", "local")
    lake: Path = field(default_factory=lambda: _path("MIZAN_LAKE", ROOT / "lake"))
    data: Path = field(default_factory=lambda: _path("MIZAN_DATA", ROOT / "data"))
    landing: Path = field(default_factory=lambda: _path("MIZAN_LANDING", ROOT / "landing"))
    reports: Path = field(default_factory=lambda: _path("MIZAN_REPORTS", ROOT / "reports"))
    docs_demo: Path = field(default_factory=lambda: _path("MIZAN_DEMO", ROOT / "docs" / "demo"))
    s3_bucket: str = os.environ.get("MIZAN_S3_BUCKET", "mizan-lake")
    s3_endpoint: str | None = os.environ.get("MIZAN_S3_ENDPOINT")
    api_base: str = os.environ.get("MIZAN_API_BASE", "")
    oltp_dsn: str = os.environ.get("MIZAN_OLTP_DSN", "")
    spark_master: str = os.environ.get("MIZAN_SPARK_MASTER", "local[2]")

    def bronze(self, source: str) -> str:
        return self._lake_uri("bronze", source)

    def silver(self, table: str) -> str:
        return self._lake_uri("silver", table)

    def gold(self, table: str) -> str:
        return self._lake_uri("gold", table)

    def _lake_uri(self, layer: str, name: str) -> str:
        if self.storage == "s3":
            return f"s3a://{self.s3_bucket}/{layer}/{name}"
        return str(self.lake / layer / name)


@dataclass(frozen=True)
class RunContext:
    run_id: str
    engine: str
    batch: str
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat(timespec="seconds"))

    @classmethod
    def new(cls, engine: str, batch: str) -> "RunContext":
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        return cls(run_id=f"run-{stamp}-{batch}", engine=engine, batch=batch)


def settings(**overrides) -> Settings:
    base = Settings()
    return replace(base, **overrides) if overrides else base
