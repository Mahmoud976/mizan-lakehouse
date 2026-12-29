"""Incremental loading: watermarks, manifests and cursors move only after a write."""
from __future__ import annotations

import importlib.util
import json
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def test_oltp_pending_moves_one_batch_at_a_time(isolated):
    from mizan.connectors.oltp import OLTPConnector

    connector = OLTPConnector(isolated)
    batches = connector.batches()
    assert len(batches) == 24
    assert connector.pending("next") == batches[:1]
    assert connector.pending("all") == batches


def test_oltp_watermark_only_advances_after_commit(isolated):
    from mizan.connectors.oltp import OLTPConnector

    connector = OLTPConnector(isolated)
    before = connector.state()
    batch = connector.pending("next")[0]
    frames = connector.read_batch(batch)
    assert connector.state() == before, "reading must not move the watermark"
    connector.commit(batch, frames)
    assert connector.state()["last_batch"] == batch


def test_oltp_ingest_is_incremental_and_idempotent(isolated):
    from mizan.config import RunContext
    from mizan.engine import DuckDBEngine
    from mizan.layers import bronze

    engine = DuckDBEngine()
    ctx = RunContext.new("duckdb", "inc")
    try:
        first = bronze.ingest_oltp(engine, isolated, ctx, mode="next")
        assert first, "the first batch should land rows"
        second = bronze.ingest_oltp(engine, isolated, ctx, mode="next")
        assert second, "the second call should pick up the next batch"
        assert bronze.ingest_oltp(engine, isolated, ctx, mode="all")
        assert bronze.ingest_oltp(engine, isolated, ctx, mode="all") == {}, "watermark is current: no-op"
    finally:
        engine.close()


def test_file_manifest_skips_known_files(isolated, tmp_path):
    from dataclasses import replace

    from mizan.connectors.files import FileConnector

    landing = tmp_path / "landing"
    landing.mkdir()
    settings = replace(isolated, landing=landing)
    path = landing / "returns_2026-12.csv"
    pd.DataFrame(
        {
            "return_id": ["R900001"],
            "order_id": ["O0000001"],
            "order_item_id": ["I00000001"],
            "returned_ts": ["2026-12-02T10:00:00"],
            "quantity": [1],
            "reason": ["damaged"],
            "refund_amount": [10.0],
        }
    ).to_csv(path, index=False)

    connector = FileConnector(settings)
    assert path in [p for p, _ in connector.pending()]
    connector.commit(path, rows=1)
    assert path not in [p for p, _ in connector.pending()]
    path.unlink()


def test_api_connector_pages_over_http(isolated):
    from dataclasses import replace

    from mizan.connectors.api import APIConnector

    spec = importlib.util.spec_from_file_location("mizan_mock_api", ROOT / "infra" / "api" / "server.py")
    server_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(server_module)
    server_module.DATA_DIR = str(Path(isolated.data) / "api")

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), server_module.Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{httpd.server_address[1]}"
        connector = APIConnector(replace(isolated, api_base=base), page_size=100)
        frame, cursor = connector.pull("fx")
        assert len(frame) > 100, "the connector must follow pages, not stop at one"
        assert cursor == frame["rate_date"].max()
        carriers, _ = connector.pull("carriers")
        assert len(carriers) == len(json.loads((Path(isolated.data) / "api" / "carriers.json").read_text()))
    finally:
        httpd.shutdown()
