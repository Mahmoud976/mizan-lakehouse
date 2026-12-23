"""Gold: the dimensional model and the reporting marts on top of it.

Build order matters: dimensions, then facts (which join the dimensions), then marts.
``dim_date`` is generated in Python because a portable date spine is one line of
pandas and three dialects of SQL.
"""
from __future__ import annotations

import time

import pandas as pd

from ..config import ROOT, RunContext, Settings
from ..engine import Engine
from ..lineage import LineageEvent, emit
from ..logging_utils import get_logger
from . import silver as silver_layer

log = get_logger("mizan.gold")

SQL_DIR = ROOT / "sql" / "gold"

DIMENSIONS = ["dim_customer", "dim_product", "dim_channel", "dim_country", "dim_carrier", "dim_fx"]
FACTS = ["fact_sales", "fact_fulfilment", "fact_returns"]
MARTS = [
    "mart_revenue_monthly", "mart_category_monthly", "mart_channel_monthly", "mart_country_monthly",
    "mart_rfm", "mart_cohort_retention", "mart_delivery_sla", "mart_sla_monthly",
    "mart_product_performance", "mart_kpi_summary", "mart_sales_grain",
]
BUILD_ORDER = ["dim_date"] + DIMENSIONS + FACTS + MARTS


def build_dim_date(engine: Engine, settings: Settings, ctx: RunContext) -> int:
    started = time.perf_counter()
    bounds = engine.query("SELECT MIN(order_date) AS start_date, MAX(order_date) AS end_date FROM silver_orders")
    start, end = bounds.iloc[0]["start_date"], bounds.iloc[0]["end_date"]
    days = pd.date_range(pd.Timestamp(start), pd.Timestamp(end), freq="D")
    frame = pd.DataFrame(
        {
            "date_key": days.date,
            "year": days.year,
            "quarter": days.quarter,
            "month": days.month,
            "month_name": days.strftime("%b"),
            "month_start": days.to_period("M").start_time.date,
            "week": days.isocalendar().week.astype(int),
            "day_of_week": days.dayofweek + 1,
            "day_name": days.strftime("%a"),
            "is_weekend": days.dayofweek >= 5,
        }
    )
    rows = engine.write_df(frame, settings.gold("dim_date"))
    emit(
        settings,
        LineageEvent(
            run_id=ctx.run_id, task="gold.dim_date", layer="gold",
            inputs=["silver/orders"], outputs=["gold/dim_date"], rows=rows,
            engine=ctx.engine, duration_s=round(time.perf_counter() - started, 2),
        ),
    )
    return rows


def build(engine: Engine, settings: Settings, ctx: RunContext, tables: list[str] | None = None) -> dict[str, int]:
    silver_layer.register(engine, settings)
    targets = tables or BUILD_ORDER
    written: dict[str, int] = {}
    if "dim_date" in targets:
        written["dim_date"] = build_dim_date(engine, settings, ctx)
    for name in targets:
        if name == "dim_date":
            continue
        started = time.perf_counter()
        sql = (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")
        rows = engine.write_query(sql, settings.gold(name))
        written[name] = rows
        inputs = ["silver/*"] if name in DIMENSIONS else _inputs(name)
        emit(
            settings,
            LineageEvent(
                run_id=ctx.run_id, task=f"gold.{name}", layer="gold",
                inputs=inputs, outputs=[f"gold/{name}"], rows=rows,
                engine=ctx.engine, duration_s=round(time.perf_counter() - started, 2),
            ),
        )
        log.info("gold.%-22s %8d rows", name, rows)
        engine.register_parquet(name, settings.gold(name))
    return written


def _inputs(name: str) -> list[str]:
    mapping = {
        "fact_sales": ["silver/orders", "silver/order_items", "dim_customer", "dim_product", "dim_fx"],
        "fact_fulfilment": ["silver/shipments", "silver/orders", "dim_customer", "dim_carrier"],
        "fact_returns": ["silver/returns", "silver/order_items", "dim_product", "dim_fx"],
        "mart_revenue_monthly": ["fact_sales"],
        "mart_category_monthly": ["fact_sales"],
        "mart_channel_monthly": ["fact_sales", "dim_channel"],
        "mart_country_monthly": ["fact_sales", "dim_country"],
        "mart_rfm": ["fact_sales", "dim_customer"],
        "mart_cohort_retention": ["fact_sales"],
        "mart_delivery_sla": ["fact_fulfilment"],
        "mart_sla_monthly": ["fact_fulfilment"],
        "mart_product_performance": ["fact_sales", "dim_product", "fact_returns"],
        "mart_kpi_summary": ["fact_sales", "fact_fulfilment", "fact_returns"],
        "mart_sales_grain": ["fact_sales", "dim_channel"],
    }
    return mapping.get(name, ["fact_sales"])


def register(engine: Engine, settings: Settings) -> None:
    for name in ["dim_date"] + DIMENSIONS + FACTS + MARTS:
        engine.register_parquet(name, settings.gold(name))
