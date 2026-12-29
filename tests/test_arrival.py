"""The arrival gate: a drop that is missing, empty, truncated or short fails the run.

Same spirit as the broken-reference test in ``test_quality.py``: the point of a gate
is that you have seen it say no. Each test damages one drop and asserts the check
fails with the batch named and the two counts, before anything reaches bronze.
"""
from __future__ import annotations

import json
import shutil
from dataclasses import replace

import pytest


def _landing_copy(settings, tmp_path):
    """A private copy of the landing directory, so a test can damage one drop."""
    landing = tmp_path / "landing"
    shutil.copytree(settings.landing, landing)
    return replace(settings, landing=landing, lake=tmp_path / "lake", reports=tmp_path / "reports")


def _results(settings):
    from mizan.quality.arrival import evaluate

    return {result.name: result for result in evaluate(settings)}


def _drops(settings, kind):
    return sorted(settings.landing.glob(f"{kind}_*.csv"))


def test_a_complete_drop_passes(seeded):
    results = _results(seeded)
    assert set(results) == {"returns_drop_complete", "inventory_drop_complete"}
    for result in results.values():
        assert result.check_type == "arrival"
        assert result.passed, result.detail
        assert result.observed > 0


def test_a_truncated_drop_fails(seeded, tmp_path):
    """Half a file: the last record is cut and the write never finished."""
    settings = _landing_copy(seeded, tmp_path)
    path = _drops(settings, "returns")[5]
    text = path.read_text()
    path.write_text(text[: len(text) // 2])

    result = _results(settings)["returns_drop_complete"]
    assert not result.passed
    assert result.severity == "critical"
    assert path.name in result.detail, result.detail
    assert "incomplete line" in result.detail or "trailing newline" in result.detail, result.detail


def test_a_missing_drop_fails(seeded, tmp_path):
    """A gap in the monthly series is a missing batch, not a quiet month."""
    settings = _landing_copy(seeded, tmp_path)
    drops = _drops(settings, "returns")
    missing = drops[len(drops) // 2]
    missing.unlink()

    result = _results(settings)["returns_drop_complete"]
    assert not result.passed
    assert missing.stem.split("_")[-1] in result.detail, result.detail
    assert result.observed == len(drops) - 1
    assert result.expected.startswith(str(len(drops))), result.expected


def test_a_short_drop_fails_against_its_control_total(seeded, tmp_path):
    """When the source declares how many rows it sent, the file has to hold them."""
    settings = _landing_copy(seeded, tmp_path)
    path = _drops(settings, "inventory")[3]
    rows = len(path.read_text().splitlines()) - 1
    control = path.parent / f"{path.stem}.control.json"
    control.write_text(json.dumps({"rows": rows + 5}), encoding="utf-8")

    result = _results(settings)["inventory_drop_complete"]
    assert not result.passed
    assert f"control total {rows + 5} rows, observed {rows}" in result.detail, result.detail


def test_an_empty_drop_fails(seeded, tmp_path):
    settings = _landing_copy(seeded, tmp_path)
    path = _drops(settings, "inventory")[7]
    header = path.read_text().splitlines()[0]
    path.write_text(header + "\n", encoding="utf-8")

    result = _results(settings)["inventory_drop_complete"]
    assert not result.passed
    assert "0 rows" in result.detail, result.detail


def test_the_ingest_step_stops_before_bronze(seeded, tmp_path):
    """The gate runs in the ingest step, so a partial drop never becomes a batch."""
    from mizan.config import RunContext
    from mizan.engine import DuckDBEngine
    from mizan.layers import bronze
    from mizan.quality.arrival import ArrivalError

    settings = _landing_copy(seeded, tmp_path)
    path = _drops(settings, "returns")[2]
    text = path.read_text()
    path.write_text(text[: len(text) // 3])

    engine = DuckDBEngine()
    try:
        with pytest.raises(ArrivalError):
            bronze.ingest_files(engine, settings, RunContext.new("duckdb", "arrival"))
    finally:
        engine.close()

    assert not (settings.lake / "bronze" / "returns").exists(), "a failed drop must not land in bronze"
    report = json.loads((settings.reports / "quality.json").read_text())
    assert report["summary"]["status"] == "failed"
    failed = {check["name"] for check in report["checks"] if not check["passed"]}
    assert "returns_drop_complete" in failed


def test_the_report_carries_the_arrival_checks(lake, engine):
    """They are checks like the others: same report, same severity, same counts."""
    from mizan.config import RunContext
    from mizan.quality.checks import QualityRunner

    report = QualityRunner(engine, lake, RunContext.new("duckdb", "arrival")).run()
    by_name = {check.name: check for check in report.checks}
    assert {"returns_drop_complete", "inventory_drop_complete"} <= set(by_name)
    assert by_name["returns_drop_complete"].passed
    assert report.critical_failures == []
    assert report.as_dict()["summary"]["total"] == 40, "README quotes this number"
