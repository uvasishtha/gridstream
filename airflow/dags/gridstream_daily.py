"""Daily, serialized CAISO ingestion followed by persisted quality checks."""

import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

DEFAULT_ARGS = {"owner": "gridstream", "retries": 2, "retry_delay": timedelta(minutes=5),
                "execution_timeout": timedelta(hours=1)}

with DAG("gridstream_daily_incremental", start_date=datetime(2025, 1, 1), schedule=os.getenv("GRIDSTREAM_DAILY_SCHEDULE", "30 9 * * *"),
         catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS,
         dagrun_timeout=timedelta(hours=2), tags=["gridstream", "ingestion"]) as dag:
    ingest = BashOperator(task_id="incremental_ingestion", bash_command="gridstream incremental --end '{{ ds }}' --lookback-days 3 --interval 2 --datasets demand_forecast actual_demand wholesale_prices")
    q_forecast = BashOperator(task_id="quality_forecast", bash_command="gridstream quality --dataset demand_forecast --date '{{ ds }}'")
    q_actual = BashOperator(task_id="quality_actual", bash_command="gridstream quality --dataset actual_demand --date '{{ ds }}'")
    q_prices = BashOperator(task_id="quality_prices", bash_command="gridstream quality --dataset wholesale_prices --date '{{ ds }}'")
    ingest >> q_forecast >> q_actual >> q_prices
