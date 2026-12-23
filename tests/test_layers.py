from __future__ import annotations


def test_silver_keeps_the_newest_version(lake, engine):
    from mizan.config import settings as make_settings

    engine.register_parquet("silver_customers", lake.silver("customers"))
    total = engine.query("SELECT COUNT(*) AS n FROM silver_customers").iloc[0]["n"]
    distinct = engine.query("SELECT COUNT(DISTINCT customer_id) AS n FROM silver_customers").iloc[0]["n"]
    assert total == distinct, "silver must be one row per customer"


def test_products_are_slowly_changing(lake, engine):
    engine.register_parquet("silver_products", lake.silver("products"))
    multi = engine.query("SELECT COUNT(*) AS n FROM (SELECT product_id FROM silver_products GROUP BY 1 HAVING COUNT(*) > 1) x")
    assert multi.iloc[0]["n"] > 0, "price changes should create new product versions"


def test_tombstones_are_flagged_not_dropped(lake, engine):
    engine.register_parquet("silver_customers", lake.silver("customers"))
    deleted = engine.query("SELECT COUNT(*) AS n FROM silver_customers WHERE is_deleted").iloc[0]["n"]
    assert deleted > 0


def test_fact_sales_matches_order_lines(lake, engine):
    engine.register_parquet("fact_sales", lake.gold("fact_sales"))
    engine.register_parquet("silver_order_items", lake.silver("order_items"))
    facts = engine.query("SELECT COUNT(*) AS n FROM fact_sales").iloc[0]["n"]
    lines = engine.query("SELECT COUNT(*) AS n FROM silver_order_items").iloc[0]["n"]
    assert facts == lines


def test_cancelled_orders_are_not_revenue(lake, engine):
    engine.register_parquet("fact_sales", lake.gold("fact_sales"))
    row = engine.query(
        "SELECT SUM(CASE WHEN is_revenue = 1 THEN 1 ELSE 0 END) AS kept, COUNT(*) AS total FROM fact_sales"
    ).iloc[0]
    assert row["kept"] < row["total"], "cancelled lines must be marked as non-revenue"


def test_star_schema_joins_resolve(lake, engine):
    for table in ("fact_sales", "dim_customer", "dim_product", "dim_channel", "dim_country", "dim_fx"):
        engine.register_parquet(table, lake.gold(table))
    row = engine.query(
        """
        SELECT COUNT(*) AS n FROM fact_sales f
        LEFT JOIN dim_customer c ON c.customer_key = f.customer_key
        LEFT JOIN dim_product p ON p.product_key = f.product_key
        WHERE c.customer_key IS NULL OR p.product_key IS NULL
        """
    ).iloc[0]
    assert row["n"] == 0


def test_kpi_mart_agrees_with_fact(lake, engine):
    engine.register_parquet("fact_sales", lake.gold("fact_sales"))
    engine.register_parquet("mart_kpi_summary", lake.gold("mart_kpi_summary"))
    fact = engine.query("SELECT ROUND(SUM(revenue_usd), 2) AS revenue FROM fact_sales WHERE is_revenue = 1").iloc[0]
    kpi = engine.query("SELECT revenue_usd FROM mart_kpi_summary").iloc[0]
    assert abs(fact["revenue"] - kpi["revenue_usd"]) < 1
