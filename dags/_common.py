"""Shared settings for the Mizan DAGs.

Each Airflow task is one CLI call, so the DAG and `make run` execute the same code.
"""
from __future__ import annotations

import os

PYTHONPATH = os.environ.get("PYTHONPATH", "/opt/mizan/src")


def bash(command: str) -> str:
    return f"cd /opt/mizan && PYTHONPATH={PYTHONPATH} {command}"


DEFAULT_ARGS = {
    "owner": "mizan",
    "retries": 1,
    "retry_delay": 60,
}
