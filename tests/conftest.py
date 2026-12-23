"""Test fixtures: one deterministic lake, built once per session."""
from __future__ import annotations

import os
import sys
from dataclasses import replace
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

os.environ.setdefault("MIZAN_SEED", "7")
os.environ.setdefault("MIZAN_ENGINE", "duckdb")


@pytest.fixture(scope="session")
def settings(tmp_path_factory):
    root = tmp_path_factory.mktemp("mizan")
    os.environ["MIZAN_LAKE"] = str(root / "lake")
    os.environ["MIZAN_DATA"] = str(root / "data")
    os.environ["MIZAN_LANDING"] = str(root / "landing")
    os.environ["MIZAN_REPORTS"] = str(root / "reports")
    os.environ["MIZAN_DEMO"] = str(root / "docs" / "demo")
    (root / "landing").mkdir(parents=True, exist_ok=True)

    from mizan.config import settings as make_settings

    return make_settings()


@pytest.fixture(scope="session")
def seeded(settings):
    """The full 24-month history, generated once."""
    from mizan.generator import build, write_dataset

    write_dataset(build(settings), settings)
    return settings


@pytest.fixture()
def isolated(seeded, tmp_path):
    """A copy of the sources with its own empty lake, so a test can move state freely."""
    return replace(seeded, lake=tmp_path / "lake", reports=tmp_path / "reports", docs_demo=tmp_path / "demo")


@pytest.fixture(scope="session")
def lake(seeded):
    """The whole pipeline, run once, on the full history."""
    from mizan.config import RunContext
    from mizan.engine import DuckDBEngine
    from mizan.orchestration.runner import execute

    engine = DuckDBEngine()
    execute(engine, seeded, RunContext.new("duckdb", "all"))
    engine.close()
    return seeded


@pytest.fixture()
def engine(lake):
    from mizan.engine import DuckDBEngine

    instance = DuckDBEngine()
    yield instance
    instance.close()
