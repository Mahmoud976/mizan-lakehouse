"""Gate on data quality, then rebuild the published dashboard.

The quality task exits non-zero on a critical failure, so a bad run never publishes.
"""
from __future__ import annotations

import datetime as dt

from airflow import DAG
from airflow.operators.bash import BashOperator

from _common import DEFAULT_ARGS, bash

with DAG(
    dag_id="mizan_publish",
    description="Data-quality gate, then publish the dashboard",
    start_date=dt.datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["mizan", "quality", "publish"],
) as dag:
    gate = BashOperator(task_id="quality_gate", bash_command=bash("python -m mizan quality"))
    demo = BashOperator(task_id="publish_demo", bash_command=bash("python -m mizan demo"))
    gate >> demo
