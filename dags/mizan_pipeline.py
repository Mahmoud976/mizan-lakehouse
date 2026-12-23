"""The master DAG: ingest, then transform, then publish - each stage its own DAG."""
from __future__ import annotations

import datetime as dt

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from _common import DEFAULT_ARGS

with DAG(
    dag_id="mizan_pipeline",
    description="End-to-end run: ingest -> transform -> quality gate -> publish",
    start_date=dt.datetime(2024, 12, 1),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["mizan"],
) as dag:
    ingest = TriggerDagRunOperator(
        task_id="trigger_ingest", trigger_dag_id="mizan_ingest", wait_for_completion=True, poke_interval=15
    )
    transform = TriggerDagRunOperator(
        task_id="trigger_transform", trigger_dag_id="mizan_transform", wait_for_completion=True, poke_interval=15
    )
    publish = TriggerDagRunOperator(
        task_id="trigger_publish", trigger_dag_id="mizan_publish", wait_for_completion=True, poke_interval=15
    )
    ingest >> transform >> publish
