from __future__ import annotations

import shutil

import pandas as pd

AS_OF = "fact_sales_prices_as_of_order_date"


def _gate_on_copy(engine, lake, tmp_path, facts=None, replace=None, name="lake"):
    """Run the gate on a copy of the lake, with fact_sales optionally replaced.

    ``facts`` writes a hand-built fact table; ``replace`` gets the current one and
    returns the version to write. Everything else in the lake is untouched.
    """
    from mizan.config import RunContext
    from mizan.quality.checks import QualityRunner

    copy = type(lake)(**{**lake.__dict__, "lake": tmp_path / name})
    shutil.copytree(lake.lake, copy.lake)
    if replace is not None:
        current = engine.query(f"SELECT * FROM read_parquet('{copy.gold('fact_sales')}/*.parquet')")
        facts = replace(current, engine, copy)
    if facts is not None:
        engine.write_df(facts, copy.gold("fact_sales"))
    return QualityRunner(engine, copy, RunContext.new("duckdb", "as-of")).run()


def _as_of(report):
    return {check.name: check for check in report.checks}[AS_OF]


def _repoint(lake, engine, newest: bool):
    """The classic bug: join on product_id alone and keep one version of the dimension."""

    def mutate(facts, engine, settings):
        products = engine.query(f"SELECT * FROM read_parquet('{settings.gold('dim_product')}/*.parquet')")
        items = engine.query(f"SELECT * FROM read_parquet('{settings.silver('order_items')}/*.parquet')")
        by_product = products.sort_values("version_no").groupby("product_id")["product_key"]
        picked = by_product.last() if newest else by_product.first()
        product_of_line = items.set_index("order_item_id")["product_id"]
        regressed = facts.assign(product_key=facts["order_item_id"].map(product_of_line).map(picked))
        assert regressed["product_key"].notna().all()
        assert regressed["revenue_egp"].sum() == facts["revenue_egp"].sum(), "a version swap keeps revenue whole"
        return regressed

    return mutate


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
    report = _gate_on_copy(engine, lake, tmp_path, replace=_repoint(lake, engine, newest=True))
    failed = {check.name for check in report.critical_failures}
    assert AS_OF in failed
    assert "fact_sales_priced" not in failed, "the wrong version still prices every line"
    assert report.as_dict()["summary"]["status"] == "failed"


def test_gate_catches_prices_joined_to_the_oldest_product_version(lake, engine, tmp_path):
    """The other direction: pinning every line to the first version must fail too.

    The check is about the version that was in force, not about "not the newest":
    a join that never moves on is just as wrong, and just as invisible to revenue.
    """
    report = _gate_on_copy(engine, lake, tmp_path, replace=_repoint(lake, engine, newest=False))
    failed = {check.name for check in report.critical_failures}
    assert AS_OF in failed
    assert "fact_sales_priced" not in failed
    assert report.as_dict()["summary"]["status"] == "failed"


def _boundary(lake, engine):
    """The first product with two versions, its boundary day and one of its order items."""
    products = engine.query(f"SELECT * FROM read_parquet('{lake.gold('dim_product')}/*.parquet')")
    products = products.sort_values(["product_id", "version_no"])
    counts = products.groupby("product_id").size()
    product_id = counts[counts > 1].index[0]
    versions = products[products["product_id"] == product_id]
    old, new = versions.iloc[0], versions.iloc[1]
    boundary = pd.Timestamp(new["valid_from_date"])
    assert pd.Timestamp(old["valid_to_date"]) == boundary, "versions must be closed at the next valid_from"
    item = engine.query(
        f"SELECT order_item_id FROM read_parquet('{lake.silver('order_items')}/*.parquet') "
        f"WHERE product_id = '{product_id}' LIMIT 1"
    ).iloc[0]["order_item_id"]
    return products, old, new, boundary, item


def _lines(item, *pairs):
    return pd.DataFrame(
        [
            {
                "sales_key": index + 1,
                "order_item_id": item,
                "product_key": key,
                "date_key": pd.Timestamp(day).date(),
                "revenue_egp": 1.0,
                "revenue_usd": 1.0,
            }
            for index, (day, key) in enumerate(pairs)
        ]
    )


def test_as_of_check_pins_the_version_boundary(lake, engine, tmp_path):
    """valid_from is inclusive, valid_to is exclusive.

    A line dated on the boundary day belongs to the new version; a line dated the
    day before belongs to the old one. Both pass. Swap them and both fail, which is
    what pins the interval's two ends.
    """
    _, old, new, boundary, item = _boundary(lake, engine)
    day_before = boundary - pd.Timedelta(days=1)

    on_the_right_side = _lines(item, (day_before, old["product_key"]), (boundary, new["product_key"]))
    check = _as_of(_gate_on_copy(engine, lake, tmp_path, facts=on_the_right_side, name="right"))
    assert check.passed, check
    assert check.observed == 0

    swapped = _lines(item, (day_before, new["product_key"]), (boundary, old["product_key"]))
    check = _as_of(_gate_on_copy(engine, lake, tmp_path, facts=swapped, name="swapped"))
    assert not check.passed
    assert check.observed == 2, "the new version a day early and the old one a day late are both wrong"


def test_as_of_check_rejects_another_products_version(lake, engine, tmp_path):
    """A key whose window contains the date but belongs to a different product is wrong.

    This is why the check resolves the version from the line's product_id instead of
    only testing that the row's own key contains the date.
    """
    products, old, new, boundary, item = _boundary(lake, engine)
    middle = pd.Timestamp(old["valid_from_date"]) + (boundary - pd.Timestamp(old["valid_from_date"])) / 2
    elsewhere = products[
        (products["product_id"] != old["product_id"])
        & (products["valid_from_date"] <= middle)
        & (products["valid_to_date"] > middle)
    ]
    assert len(elsewhere) > 0, "the lake should have another product in force on the same day"
    foreign = elsewhere.iloc[0]["product_key"]
    assert foreign != old["product_key"]

    check = _as_of(_gate_on_copy(engine, lake, tmp_path, facts=_lines(item, (middle, foreign)), name="foreign"))
    assert not check.passed
    assert check.observed == 1

    correct = _as_of(_gate_on_copy(engine, lake, tmp_path, facts=_lines(item, (middle, old["product_key"])), name="own"))
    assert correct.passed, correct


def test_a_basket_either_side_of_a_boundary_prices_as_a_different_version(lake, engine):
    """The same product on consecutive days either side of a boundary.

    The pipeline's as-of join has to resolve the two days to different versions of
    the dimension; if it ever collapses to one version, this is the shape that breaks.
    """
    rows = engine.query(
        f"""
        WITH v AS (
            SELECT product_id, valid_from_date AS boundary
            FROM read_parquet('{lake.gold('dim_product')}/*.parquet')
            WHERE version_no = 2
        ),
        l AS (
            SELECT f.product_key, f.date_key, i.product_id
            FROM read_parquet('{lake.gold('fact_sales')}/*.parquet') f
            JOIN read_parquet('{lake.silver('order_items')}/*.parquet') i ON i.order_item_id = f.order_item_id
        )
        SELECT v.product_id, v.boundary,
               MIN(CASE WHEN l.date_key = CAST(v.boundary AS DATE) - INTERVAL 1 DAY THEN l.product_key END) AS key_before,
               MIN(CASE WHEN l.date_key = CAST(v.boundary AS DATE) THEN l.product_key END) AS key_at,
               COUNT(CASE WHEN l.date_key = CAST(v.boundary AS DATE) - INTERVAL 1 DAY THEN 1 END) AS lines_before,
               COUNT(CASE WHEN l.date_key = CAST(v.boundary AS DATE) THEN 1 END) AS lines_at
        FROM v JOIN l ON l.product_id = v.product_id
        GROUP BY 1, 2
        HAVING lines_before > 0 AND lines_at > 0
        ORDER BY lines_before DESC
        LIMIT 1
        """
    )
    assert len(rows) == 1, "the lake should sell some product on both sides of a version boundary"
    row = rows.iloc[0]
    versions = engine.query(
        f"SELECT product_key, version_no FROM read_parquet('{lake.gold('dim_product')}/*.parquet') "
        f"WHERE product_id = '{row['product_id']}' ORDER BY version_no"
    )
    assert row["key_before"] == versions.iloc[0]["product_key"], "the day before the boundary is the old version"
    assert row["key_at"] == versions.iloc[1]["product_key"], "the boundary day is the new version"
    assert row["key_before"] != row["key_at"]


def test_checks_are_declarative(lake):
    from mizan.quality.checks import EXPECTATIONS
    import yaml

    spec = yaml.safe_load(EXPECTATIONS.read_text())
    names = [check["name"] for check in spec["checks"]]
    assert len(names) == len(set(names)), "check names must be unique"
    assert len(names) >= 30
    assert all(check["severity"] in ("critical", "warning") for check in spec["checks"])
