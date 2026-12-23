"""Turn the gold marts into the published dashboard.

The page is one self-contained HTML file: the data is inlined as JSON, the charts
are hand-drawn SVG, and there is no CDN, no tracker and no build step at view time.
What a visitor sees is the output of one real pipeline run, named in the header.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from ..config import RunContext, Settings
from ..engine import Engine, get_engine
from ..layers import gold as gold_layer
from ..lineage import read_events, runs as lineage_runs
from ..logging_utils import get_logger
from ..orchestration.graph import TASK_DEPS

log = get_logger("mizan.demo")

TEMPLATE = Path(__file__).with_name("template.html")
PLACEHOLDER = "/*__MIZAN_DATA__*/"


def _records(frame: pd.DataFrame) -> list[dict]:
    """DataFrame -> JSON-safe list of dicts (dates as ISO strings)."""
    out = []
    for row in frame.to_dict("records"):
        clean = {}
        for key, value in row.items():
            if isinstance(value, (pd.Timestamp, datetime)):
                clean[key] = value.strftime("%Y-%m-%d")
            elif hasattr(value, "isoformat"):
                clean[key] = value.isoformat()
            elif value is None or (not isinstance(value, (list, dict)) and pd.isna(value)):
                clean[key] = None
            elif hasattr(value, "item"):
                clean[key] = value.item()
            else:
                clean[key] = value
        out.append(clean)
    return out


def _quality(settings: Settings) -> dict:
    path = settings.reports / "quality.json"
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"summary": {"total": 0, "passed": 0, "failed": 0, "pass_rate": 0, "status": "unknown"}, "checks": []}


def _lineage(settings: Settings) -> dict:
    events = read_events(settings)
    latest_run = events[-1]["run_id"] if events else None
    run_events = [e for e in events if e["run_id"] == latest_run]
    rows_by_task: dict[str, int] = {}
    seconds_by_task: dict[str, float] = {}
    for event in run_events:
        rows_by_task[event["task"]] = rows_by_task.get(event["task"], 0) + int(event["rows"])
        seconds_by_task[event["task"]] = seconds_by_task.get(event["task"], 0.0) + float(event["duration_s"])

    # Layered layout: column = longest path from a root, row = order within the column.
    depth: dict[str, int] = {}

    def depth_of(name: str) -> int:
        if name in depth:
            return depth[name]
        deps = TASK_DEPS.get(name, [])
        depth[name] = 0 if not deps else max(depth_of(dep) for dep in deps) + 1
        return depth[name]

    for name in TASK_DEPS:
        depth_of(name)
    order = list(TASK_DEPS)
    columns: dict[int, list[str]] = {}
    for name, column in sorted(depth.items(), key=lambda item: (item[1], order.index(item[0]))):
        columns.setdefault(column, []).append(name)
    width, height = 960, 300
    col_w = width / (max(columns) + 1)
    nodes = []
    for column, names in columns.items():
        for row, name in enumerate(names):
            nodes.append(
                {
                    "id": name,
                    "layer": name.split(".")[0],
                    "col": column,
                    "x": round(col_w * column + col_w / 2, 1),
                    "y": round(height / (len(names) + 1) * (row + 1), 1),
                    "rows": rows_by_task.get(name, 0),
                    "seconds": round(seconds_by_task.get(name, 0.0), 2),
                }
            )
    edges = [{"from": dep, "to": name} for name, deps in TASK_DEPS.items() for dep in deps]

    sources: dict[str, dict] = {}
    for event in run_events:
        if not event["task"].startswith("bronze."):
            continue
        _, source, _table = event["task"].split(".", 2)
        entry = sources.setdefault(source, {"source": source, "tables": 0, "rows": 0})
        entry["tables"] += 1
        entry["rows"] += int(event["rows"])
    strategies = {
        "oltp": "watermark on updated_at + tombstone merge",
        "files": "sha256 manifest, new files only",
        "api": "cursor pagination on since",
    }
    for entry in sources.values():
        entry["strategy"] = strategies.get(entry["source"], "")

    return {
        "run_id": latest_run,
        "nodes": nodes,
        "edges": edges,
        "sources": sorted(sources.values(), key=lambda s: s["source"]),
        "tasks": len(run_events),
        "rows": sum(rows_by_task.values()),
        "runs": lineage_runs(settings)[:8],
        "width": width,
        "height": height,
    }


def collect(engine: Engine, settings: Settings) -> dict:
    gold_layer.register(engine, settings)
    kpi = _records(engine.query("SELECT * FROM mart_kpi_summary"))[0]
    monthly = _records(engine.query("SELECT * FROM mart_revenue_monthly ORDER BY month"))
    grain = _records(engine.query("SELECT * FROM mart_sales_grain ORDER BY month"))
    categories = _records(
        engine.query(
            "SELECT category, ROUND(SUM(revenue_usd), 2) AS revenue_usd, SUM(units) AS units, "
            "ROUND(SUM(margin_usd), 2) AS margin_usd, "
            "ROUND(100.0 * SUM(margin_usd) / NULLIF(SUM(revenue_usd), 0), 2) AS margin_pct "
            "FROM mart_sales_grain GROUP BY 1 ORDER BY 2 DESC"
        )
    )
    channels = _records(
        engine.query(
            "SELECT channel, ROUND(SUM(revenue_usd), 2) AS revenue_usd, SUM(orders) AS orders "
            "FROM mart_sales_grain GROUP BY 1 ORDER BY 2 DESC"
        )
    )
    countries = _records(
        engine.query(
            "SELECT country_code, ROUND(SUM(revenue_usd), 2) AS revenue_usd, SUM(orders) AS orders "
            "FROM mart_country_monthly GROUP BY 1 ORDER BY 2 DESC"
        )
    )
    cohorts = _records(
        engine.query(
            "SELECT * FROM mart_cohort_retention WHERE months_since <= 11 ORDER BY cohort_month, months_since"
        )
    )
    rfm = _records(
        engine.query(
            "SELECT rfm_segment AS segment, COUNT(*) AS customers, ROUND(SUM(revenue_usd), 2) AS revenue_usd, "
            "ROUND(AVG(CAST(recency_days AS DOUBLE)), 1) AS avg_recency_days "
            "FROM mart_rfm GROUP BY 1 ORDER BY 3 DESC"
        )
    )
    sla = _records(engine.query("SELECT * FROM mart_delivery_sla ORDER BY on_time_pct DESC"))
    sla_monthly = _records(engine.query("SELECT * FROM mart_sla_monthly ORDER BY month"))
    products = _records(
        engine.query(
            "SELECT product_name, category, revenue_usd, units, margin_pct, return_rate_pct "
            "FROM mart_product_performance WHERE revenue_rank <= 12 ORDER BY revenue_rank"
        )
    )
    bronze_rows = 0
    for table in ("customers", "products", "orders", "order_items", "payments", "shipments",
                  "returns", "inventory", "fx", "carriers"):
        engine.register_parquet(f"bronze_{table}", settings.bronze(table))
        bronze_rows += int(engine.query(f"SELECT COUNT(*) AS n FROM bronze_{table}").iloc[0]["n"])
    dims = engine.query(
        "SELECT (SELECT COUNT(*) FROM dim_customer) AS customers, "
        "(SELECT COUNT(*) FROM dim_product) AS product_versions, "
        "(SELECT COUNT(*) FROM dim_date) AS dates, "
        "(SELECT COUNT(*) FROM fact_sales) AS sales_rows, "
        "(SELECT COUNT(*) FROM fact_fulfilment) AS shipment_rows, "
        "(SELECT COUNT(*) FROM fact_returns) AS return_rows"
    ).iloc[0].to_dict()

    lineage = _lineage(settings)
    quality = _quality(settings)
    return {
        "meta": {
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "run_id": lineage["run_id"],
            "engine": settings.engine,
            "rows_ingested": bronze_rows,
            "tasks": len(TASK_DEPS),
            "events": lineage["tasks"],
            "period_start": kpi["period_start"],
            "period_end": kpi["period_end"],
            "counts": {k: int(v) for k, v in dims.items()},
            "source_note": "Synthetic sources generated by the repository (seed 42); the pipeline, not the data, is the subject.",
        },
        "kpi": kpi,
        "monthly": monthly,
        "grain": grain,
        "categories": categories,
        "channels": channels,
        "countries": countries,
        "cohorts": cohorts,
        "rfm": rfm,
        "sla": sla,
        "sla_monthly": sla_monthly,
        "products": products,
        "quality": quality,
        "lineage": lineage,
    }


def render(data: dict) -> str:
    template = TEMPLATE.read_text(encoding="utf-8")
    payload = json.dumps(data, separators=(",", ":"), default=str).replace("</", "<\\/")
    return template.replace(PLACEHOLDER, payload)


def build_demo(settings: Settings, ctx: RunContext | None = None) -> dict:
    engine = get_engine(settings)
    try:
        data = collect(engine, settings)
    finally:
        engine.close()
    html = render(data)
    out_dir = settings.docs_demo
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "index.html").write_text(html, encoding="utf-8")
    (out_dir / "data.json").write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    log.info("demo: wrote %s (%.0f KB)", out_dir / "index.html", len(html) / 1024)
    return {
        "index": str(out_dir / "index.html"),
        "kb": round(len(html) / 1024, 1),
        "run_id": data["meta"]["run_id"],
        "checks_passed": data["quality"]["summary"].get("passed"),
        "checks_total": data["quality"]["summary"].get("total"),
    }
