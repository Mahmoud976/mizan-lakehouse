"""The Spark path has to agree with the DuckDB path, or the promise is empty."""
from __future__ import annotations

import pytest


def test_days_between_renders_per_dialect():
    from mizan.engine import DuckDBEngine

    sql = "SELECT days_between(a, b) AS d FROM t"
    duck = DuckDBEngine()
    assert "CAST(CAST(b AS DATE)" in duck.render(sql)
    duck.close()

    pyspark = pytest.importorskip("pyspark")
    from mizan.engine import SparkEngine

    spark = SparkEngine(master="local[1]", app_name="mizan-parity")
    try:
        assert "DATEDIFF(b, a)" in spark.render(sql)
    finally:
        spark.close()


def test_spark_matches_duckdb_on_a_small_frame(lake):
    pytest.importorskip("pyspark")
    import pandas as pd

    from mizan.engine import DuckDBEngine, SparkEngine

    frame = pd.DataFrame({"k": ["a", "a", "b"], "v": [1.0, 2.5, 3.0]})
    query = "SELECT k, ROUND(SUM(v), 2) AS total, COUNT(*) AS n FROM t GROUP BY k ORDER BY k"

    duck = DuckDBEngine()
    duck.register_df("t", frame)
    duck_result = duck.query(query)
    duck.close()

    spark = SparkEngine(master="local[1]", app_name="mizan-parity")
    try:
        spark.register_df("t", frame)
        spark_result = spark.query(query)
    finally:
        spark.close()

    assert duck_result.to_dict("records") == spark_result.to_dict("records")
