"""Bronze: raw rows exactly as the source delivered them, plus ingest metadata.

Nothing is cleaned here beyond type normalisation any query needs (timestamps,
booleans). Bronze is the system of record: every batch is kept, so a silver rule can
change and be replayed without going back to the source.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone

import pandas as pd

from ..config import RunContext, Settings
from ..connectors.api import ENDPOINTS, APIConnector
from ..connectors.files import FileConnector
from ..connectors.oltp import OLTPConnector
from ..engine import Engine
from ..lineage import LineageEvent, emit
from ..logging_utils import get_logger
from ..quality import arrival

log = get_logger("mizan.bronze")

DATETIME_COLUMNS = {
    "customers": ["signup_ts", "updated_at"],
    "products": ["launched_ts", "updated_at"],
    "orders": ["order_ts", "updated_at"],
    "order_items": ["updated_at"],
    "payments": ["paid_ts", "updated_at"],
    "shipments": ["shipped_ts", "promised_ts", "delivered_ts", "updated_at"],
    "returns": ["returned_ts"],
    "inventory": ["snapshot_date"],
    "fx": ["rate_date"],
    "carriers": ["effective_from"],
}
BOOL_COLUMNS = {"is_deleted", "marketing_opt_in"}


def normalise(frame: pd.DataFrame, table: str, source: str, batch: str) -> pd.DataFrame:
    frame = frame.copy()
    for column in DATETIME_COLUMNS.get(table, []):
        if column in frame.columns:
            frame[column] = pd.to_datetime(frame[column], errors="coerce")
    for column in BOOL_COLUMNS & set(frame.columns):
        frame[column] = frame[column].astype("boolean").fillna(False).astype(bool)
    frame["_source"] = source
    frame["_batch"] = batch
    frame["_ingest_ts"] = pd.Timestamp(datetime.now(timezone.utc))
    return frame


def _write(engine: Engine, settings: Settings, ctx: RunContext, table: str,
           frame: pd.DataFrame, source: str, batch: str) -> int:
    started = time.perf_counter()
    prepared = normalise(frame, table, source, batch)
    engine.write_df(prepared, settings.bronze(table), partition=f"batch={batch}")
    rows = int(len(prepared))
    emit(
        settings,
        LineageEvent(
            run_id=ctx.run_id,
            task=f"bronze.{source}.{table}",
            layer="bronze",
            inputs=[f"{source}:{batch}"],
            outputs=[f"bronze/{table}/batch={batch}"],
            rows=rows,
            engine=ctx.engine,
            duration_s=round(time.perf_counter() - started, 2),
        ),
    )
    return rows


def ingest_oltp(engine: Engine, settings: Settings, ctx: RunContext, mode: str = "all") -> dict[str, int]:
    """Watermark-driven extraction; one bronze partition per source batch."""
    connector = OLTPConnector(settings)
    written: dict[str, int] = {}
    if settings.oltp_dsn:
        live = connector.extract_live()
        batches: list[tuple[str, dict]] = [live] if live else []
    else:
        batches = [(batch, connector.read_batch(batch)) for batch in connector.pending(mode)]
    if not batches:
        log.info("oltp: nothing pending")
    for batch, tables in batches:
        for table, frame in tables.items():
            written[table] = written.get(table, 0) + _write(engine, settings, ctx, table, frame, "oltp", batch)
        connector.commit(batch, tables)  # only after every table of the batch landed
    return written


def ingest_files(engine: Engine, settings: Settings, ctx: RunContext) -> dict[str, int]:
    """Manifest-driven extraction of files that landed since the last run.

    The drops are checked for arrival and completeness before any of them is read:
    a missing, empty, truncated or short drop raises here, so silver is never rebuilt
    from a partial batch and the manifest does not move past a file that failed.
    """
    connector = FileConnector(settings)
    arrival.gate(arrival.evaluate(settings), settings, ctx)
    written: dict[str, int] = {}
    pending = connector.pending()
    if not pending:
        log.info("files: nothing new in %s", settings.landing)
    for path, kind in pending:
        frame = connector.read(path)
        written[kind] = written.get(kind, 0) + _write(engine, settings, ctx, kind, frame, "files", path.name.replace(".csv", ""))
        connector.commit(path, len(frame))
    return written


def ingest_api(engine: Engine, settings: Settings, ctx: RunContext) -> dict[str, int]:
    """Cursor-driven extraction from the vendor API."""
    connector = APIConnector(settings)
    written: dict[str, int] = {}
    for endpoint in ENDPOINTS:
        frame, cursor = connector.pull(endpoint)
        if frame.empty:
            continue
        written[endpoint] = _write(engine, settings, ctx, endpoint, frame, "api", f"{ctx.batch}-{endpoint}")
        connector.commit(endpoint, cursor)
    return written
