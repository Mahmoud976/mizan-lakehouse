"""Land every source into bronze: OLTP change sets, landing files, vendor API."""
from __future__ import annotations

import datetime as dt

from airflow import DAG
from airflow.operators.bash import BashOperator

from _common import DEFAULT_ARGS, bash

with DAG(
    dag_id="mizan_ingest",
    description="Incremental ingestion into the bronze layer",
    start_date=dt.datetime(2024, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["mizan", "bronze"],
) as dag:
    oltp = BashOperator(task_id="ingest_oltp", bash_command=bash("python -m mizan ingest --mode next"))
    files = BashOperator(task_id="ingest_files", bash_command=bash("python -m mizan ingest --mode next"))
    api = BashOperator(task_id="ingest_api", bash_command=bash("python -m mizan ingest --mode next"))
    oltp >> files >> api
