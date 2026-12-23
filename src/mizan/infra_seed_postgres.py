"""Load the generated OLTP snapshots into Postgres so the stack has a real database.

Creates the ``source`` schema, copies each ``data/oltp/<table>.csv`` in with
``COPY``, then hands the pipeline a live source it can read incrementally.
"""
from __future__ import annotations

import io
import os
from pathlib import Path

from .config import settings as make_settings
from .logging_utils import get_logger

log = get_logger("mizan.seed_postgres")

TABLES = ["customers", "products", "orders", "order_items", "payments", "shipments"]


def main() -> int:
    dsn = os.environ.get("MIZAN_OLTP_DSN")
    if not dsn:
        raise SystemExit("MIZAN_OLTP_DSN is not set; nothing to seed")
    import psycopg

    settings = make_settings()
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS source")
        for table in TABLES:
            path = Path(settings.data) / "oltp" / f"{table}.csv"
            if not path.exists():
                log.warning("no snapshot for %s, skipped", table)
                continue
            conn.execute(f"DROP TABLE IF EXISTS source.{table}")
            # Build the table from the CSV header, then COPY the rows in.
            import csv

            with path.open(newline="", encoding="utf-8") as handle:
                header = next(csv.reader(handle))
            columns = ", ".join(f'"{column}" text' for column in header)
            conn.execute(f"CREATE TABLE source.{table} ({columns})")
            with path.open("rb") as handle:
                with conn.cursor() as cur:
                    with cur.copy(f"COPY source.{table} FROM STDIN WITH (FORMAT csv, HEADER true)") as copy:
                        for chunk in iter(lambda: handle.read(1 << 20), b""):
                            copy.write(chunk)
            count = conn.execute(f"SELECT COUNT(*) FROM source.{table}").fetchone()[0]
            log.info("source.%s <- %s rows", table, count)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS orders_updated_at ON source.orders (updated_at)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
