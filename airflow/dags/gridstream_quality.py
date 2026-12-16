"""Standalone daily persisted quality validation DAG."""

import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG("gridstream_quality_validation", start_date=datetime(2025, 1, 1), schedule=os.getenv("GRIDSTREAM_QUALITY_SCHEDULE", "0 12 * * *"),
         catchup=False, max_active_runs=1, dagrun_timeout=timedelta(hours=1),
         tags=["gridstream", "quality"]) as dag:
    forecast = BashOperator(task_id="forecast_quality", retries=1, execution_timeout=timedelta(minutes=15), bash_command="gridstream quality --dataset demand_forecast --date '{{ ds }}'")
    actual = BashOperator(task_id="actual_quality", retries=1, execution_timeout=timedelta(minutes=15), bash_command="gridstream quality --dataset actual_demand --date '{{ ds }}'")
    prices = BashOperator(task_id="price_quality", retries=1, execution_timeout=timedelta(minutes=15), bash_command="gridstream quality --dataset wholesale_prices --date '{{ ds }}'")
    forecast >> actual >> prices
