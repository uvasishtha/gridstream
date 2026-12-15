"""Manually triggered, bounded historical forecast backfill."""

from datetime import datetime, timedelta

from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG("gridstream_historical_backfill", start_date=datetime(2025, 1, 1), schedule=None,
         catchup=False, max_active_runs=1, dagrun_timeout=timedelta(days=2),
         params={"start": Param("2025-01-01", type="string", pattern="^\\d{4}-\\d{2}-\\d{2}$"),
                 "end": Param("2025-01-07", type="string", pattern="^\\d{4}-\\d{2}-\\d{2}$"),
                 "datasets": Param(["demand_forecast"], type="array",
                                   items={"type": "string", "enum": ["demand_forecast", "actual_demand", "wholesale_prices"]})},
         tags=["gridstream", "backfill"]) as dag:
    BashOperator(task_id="bounded_backfill", retries=1, retry_delay=timedelta(minutes=10),
                 execution_timeout=timedelta(days=1),
                 bash_command="gridstream backfill --start '{{ params.start }}' --end '{{ params.end }}' --interval 3 --datasets {{ params.datasets | join(' ') }}")
