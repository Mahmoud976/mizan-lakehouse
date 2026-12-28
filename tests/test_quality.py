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


def test_gate_catches_prices_joined_to_the_current_product_version(lake, engine, tmp_path):
    """Re-point every line at today's product version: the as-of check must fail.

    This is the regression the total-revenue checks cannot see. Pricing every line
    against the current version of the dimension moves value between categories
    and between margins while the sum of revenue stays exactly the same.
    """
    from mizan.config import RunContext
    from mizan.quality.checks import QualityRunner

    broken = type(lake)(**{**lake.__dict__, "lake": tmp_path / "lake"})
    shutil.copytree(lake.lake, broken.lake)
    facts = engine.query(f"SELECT * FROM read_parquet('{broken.gold('fact_sales')}/*.parquet')")
    items = engine.query(f"SELECT * FROM read_parquet('{broken.silver('order_items')}/*.parquet')")
    products = engine.query(f"SELECT * FROM read_parquet('{broken.gold('dim_product')}/*.parquet')")

    # The bug: join on product_id alone and keep the newest version of the dimension.
    current = products.sort_values("version_no").groupby("product_id")["product_key"].last()
    product_of_line = items.set_index("order_item_id")["product_id"]
    regressed = facts.assign(product_key=facts["order_item_id"].map(product_of_line).map(current))
    assert regressed["product_key"].notna().all()
    assert regressed["revenue_egp"].sum() == facts["revenue_egp"].sum()
    engine.write_df(regressed, broken.gold("fact_sales"))

    report = QualityRunner(engine, broken, RunContext.new("duckdb", "broken")).run()
    failed = {check.name for check in report.critical_failures}
    assert "fact_sales_prices_as_of_order_date" in failed
    assert "fact_sales_priced" not in failed, "the wrong version still prices every line"
    assert report.as_dict()["summary"]["status"] == "failed"


def test_checks_are_declarative(lake):
    from mizan.quality.checks import EXPECTATIONS
    import yaml

    spec = yaml.safe_load(EXPECTATIONS.read_text())
    names = [check["name"] for check in spec["checks"]]
    assert len(names) == len(set(names)), "check names must be unique"
    assert len(names) >= 30
    assert all(check["severity"] in ("critical", "warning") for check in spec["checks"])
