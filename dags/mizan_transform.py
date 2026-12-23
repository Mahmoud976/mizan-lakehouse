"""Bronze -> silver -> gold: conformed tables, then the dimensional model and marts."""
from __future__ import annotations

import datetime as dt

from airflow import DAG
from airflow.operators.bash import BashOperator

from _common import DEFAULT_ARGS, bash

with DAG(
    dag_id="mizan_transform",
    description="Silver conformance, gold star schema and marts",
    start_date=dt.datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["mizan", "silver", "gold"],
) as dag:
    silver = BashOperator(task_id="build_silver", bash_command=bash("python -m mizan silver"))
    gold = BashOperator(task_id="build_gold", bash_command=bash("python -m mizan gold"))
    silver >> gold
