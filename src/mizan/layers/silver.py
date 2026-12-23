"""Silver: typed, deduplicated, conformed tables - one row per entity, newest wins.

Each table is one SQL file in ``sql/silver``. Silver is rebuilt from bronze on every
run, which keeps it idempotent: rerunning a failed pipeline never double-counts.
"""
from __future__ import annotations

import time

from ..config import ROOT, RunContext, Settings
from ..engine import Engine
from ..lineage import LineageEvent, emit
from ..logging_utils import get_logger

log = get_logger("mizan.silver")

SILVER_TABLES = [
    "customers", "products", "orders", "order_items", "payments", "shipments",
    "returns", "inventory", "fx", "carriers",
]

SQL_DIR = ROOT / "sql" / "silver"


def build(engine: Engine, settings: Settings, ctx: RunContext, tables: list[str] | None = None) -> dict[str, int]:
    written: dict[str, int] = {}
    for table in tables or SILVER_TABLES:
        started = time.perf_counter()
        engine.register_parquet(f"bronze_{table}", settings.bronze(table))
        sql = (SQL_DIR / f"{table}.sql").read_text(encoding="utf-8")
        rows = engine.write_query(sql, settings.silver(table))
        written[table] = rows
        emit(
            settings,
            LineageEvent(
                run_id=ctx.run_id,
                task=f"silver.{table}",
                layer="silver",
                inputs=[f"bronze/{table}"],
                outputs=[f"silver/{table}"],
                rows=rows,
                engine=ctx.engine,
                duration_s=round(time.perf_counter() - started, 2),
            ),
        )
        log.info("silver.%-12s %8d rows", table, rows)
    return written


def register(engine: Engine, settings: Settings) -> None:
    """Expose every silver table as a view (used by gold and the quality runner)."""
    for table in SILVER_TABLES:
        engine.register_parquet(f"silver_{table}", settings.silver(table))
