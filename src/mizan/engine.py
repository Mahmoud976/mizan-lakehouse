"""Two execution engines, one contract.

Every transform in Mizan is a SQL statement (see ``sql/silver`` and ``sql/gold``),
so the same pipeline runs on DuckDB on a laptop and on Spark in the cluster.
A lake table is a directory of Parquet files; a batch is one subdirectory.
"""
from __future__ import annotations

import re
import shutil
from pathlib import Path

import pandas as pd

from .logging_utils import get_logger

log = get_logger("mizan.engine")


class Engine:
    name = "base"

    #: ``days_between(a, b)`` is the one place the dialects disagree:
    #: DuckDB subtracts dates into an integer, Spark yields an interval.
    def render(self, sql: str) -> str:
        return re.sub(
            r"days_between\(\s*([^,()]+?)\s*,\s*([^,()]+?)\s*\)",
            lambda m: self._days_between(m.group(1), m.group(2)),
            sql,
        )

    def _days_between(self, start: str, end: str) -> str:  # pragma: no cover - dialect hook
        raise NotImplementedError

    def register_parquet(self, view: str, table_uri: str) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def register_df(self, view: str, df: pd.DataFrame) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def query(self, sql: str) -> pd.DataFrame:  # pragma: no cover - interface
        raise NotImplementedError

    def write_query(self, sql: str, table_uri: str, partition: str | None = None) -> int:
        """Run ``sql`` and write the result to a lake table directory."""
        raise NotImplementedError

    def write_df(self, df: pd.DataFrame, table_uri: str, partition: str | None = None) -> int:
        raise NotImplementedError

    def close(self) -> None:  # pragma: no cover - interface
        return None


class DuckDBEngine(Engine):
    """Single-file analytical engine: no server, no cluster, ~1 GB of RAM."""

    name = "duckdb"

    def __init__(self) -> None:
        import duckdb

        self.con = duckdb.connect()
        self.con.execute("SET TimeZone='UTC'")

    def register_parquet(self, view: str, table_uri: str) -> None:
        pattern = f"{table_uri.rstrip('/')}/**/*.parquet"
        self.con.execute(
            f"CREATE OR REPLACE VIEW {view} AS "
            f"SELECT * FROM read_parquet('{pattern}', union_by_name=true)"
        )

    def register_df(self, view: str, df: pd.DataFrame) -> None:
        self.con.register(view, df)

    def _days_between(self, start: str, end: str) -> str:
        return f"CAST(CAST({end} AS DATE) - CAST({start} AS DATE) AS INTEGER)"

    def query(self, sql: str) -> pd.DataFrame:
        return self.con.execute(self.render(sql)).fetchdf()

    def write_query(self, sql: str, table_uri: str, partition: str | None = None) -> int:
        sql = self.render(sql)
        dest = Path(table_uri) / partition if partition else Path(table_uri)
        dest.mkdir(parents=True, exist_ok=True)
        target = dest / "data.parquet"
        rows = self.con.execute(f"SELECT COUNT(*) FROM ({sql})").fetchone()[0]
        self.con.execute(f"COPY ({sql}) TO '{target}' (FORMAT PARQUET)")
        return int(rows)

    def write_df(self, df: pd.DataFrame, table_uri: str, partition: str | None = None) -> int:
        dest = Path(table_uri) / partition if partition else Path(table_uri)
        dest.mkdir(parents=True, exist_ok=True)
        df.to_parquet(dest / "data.parquet", index=False)
        return len(df)

    def close(self) -> None:
        self.con.close()


class SparkEngine(Engine):
    """PySpark. ``local[*]`` for CI and laptops, a real cluster in Docker Compose."""

    name = "spark"

    def __init__(self, master: str = "local[2]", app_name: str = "mizan"):
        from pyspark.sql import SparkSession

        self.spark = (
            SparkSession.builder.appName(app_name)
            .master(master)
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.parquet.compression.codec", "snappy")
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("ERROR")

    def register_parquet(self, view: str, table_uri: str) -> None:
        self.spark.read.parquet(table_uri).createOrReplaceTempView(view)

    def register_df(self, view: str, df: pd.DataFrame) -> None:
        self.spark.createDataFrame(df).createOrReplaceTempView(view)

    def _days_between(self, start: str, end: str) -> str:
        return f"DATEDIFF({end}, {start})"

    def query(self, sql: str) -> pd.DataFrame:
        return self.spark.sql(self.render(sql)).toPandas()

    def write_query(self, sql: str, table_uri: str, partition: str | None = None) -> int:
        sql = self.render(sql)
        dest = f"{table_uri.rstrip('/')}/{partition}" if partition else table_uri
        frame = self.spark.sql(sql)
        rows = frame.count()
        self._clean(dest)
        frame.write.mode("overwrite").parquet(dest)
        return int(rows)

    def write_df(self, df: pd.DataFrame, table_uri: str, partition: str | None = None) -> int:
        dest = f"{table_uri.rstrip('/')}/{partition}" if partition else table_uri
        self._clean(dest)
        self.spark.createDataFrame(df).write.mode("overwrite").parquet(dest)
        return len(df)

    @staticmethod
    def _clean(dest: str) -> None:
        if dest.startswith("s3"):
            return
        path = Path(dest)
        if path.exists():
            shutil.rmtree(path)

    def close(self) -> None:
        self.spark.stop()


def get_engine(settings) -> Engine:
    if settings.engine == "spark":
        return SparkEngine(master=settings.spark_master)
    if settings.engine == "duckdb":
        return DuckDBEngine()
    raise ValueError(f"unknown engine: {settings.engine!r} (expected 'duckdb' or 'spark')")
