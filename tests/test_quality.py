from __future__ import annotations

import shutil

import pandas as pd


def test_contract_passes_on_a_healthy_lake(lake, engine):
    from mizan.config import RunContext
    from mizan.quality.checks import QualityRunner

    report = QualityRunner(engine, lake, RunContext.new("duckdb", "test")).run()
    assert report.critical_failures == []
    assert report.pass_rate > 95


def test_gate_catches_a_broken_reference(lake, engine, tmp_path):
    """Delete customers that still have orders: the referential check must fail."""
    from mizan.config import RunContext
    from mizan.quality.checks import QualityRunner

    broken = type(lake)(**{**lake.__dict__, "lake": tmp_path / "lake"})
    shutil.copytree(lake.lake, broken.lake)
    customers = engine.query(f"SELECT * FROM read_parquet('{broken.silver('customers')}/*.parquet')")
    engine.register_parquet("silver_orders", broken.silver("orders"))
    referenced = engine.query("SELECT DISTINCT customer_id FROM silver_orders").iloc[0:0]
    keep = engine.query("SELECT DISTINCT customer_id FROM silver_orders").head(100)["customer_id"].tolist()
    trimmed = customers[~customers["customer_id"].isin(keep)]
    engine.write_df(trimmed, broken.silver("customers"))

    report = QualityRunner(engine, broken, RunContext.new("duckdb", "broken")).run()
    failed = {check.name for check in report.critical_failures}
    assert "orders_customer_fk" in failed
    assert report.as_dict()["summary"]["status"] == "failed"


def test_checks_are_declarative(lake):
    from mizan.quality.checks import EXPECTATIONS
    import yaml

    spec = yaml.safe_load(EXPECTATIONS.read_text())
    names = [check["name"] for check in spec["checks"]]
    assert len(names) == len(set(names)), "check names must be unique"
    assert len(names) >= 30
    assert all(check["severity"] in ("critical", "warning") for check in spec["checks"])
