"""Retry only known failed forecast trade dates in a recent bounded window."""

import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG("gridstream_failed_recovery", start_date=datetime(2025, 1, 1), schedule=os.getenv("GRIDSTREAM_RECOVERY_SCHEDULE", "15 11 * * *"),
         catchup=False, max_active_runs=1, dagrun_timeout=timedelta(hours=2),
         tags=["gridstream", "recovery"]) as dag:
    BashOperator(task_id="retry_failed_dates", retries=1,
                 execution_timeout=timedelta(hours=1),
                 bash_command="gridstream backfill --start '{{ macros.ds_add(ds, -7) }}' --end '{{ ds }}' --retry-failed --interval 3 --datasets demand_forecast actual_demand wholesale_prices")
