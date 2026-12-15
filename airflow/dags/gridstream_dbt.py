"""Build documented analytical models after the ingestion window."""

import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG("gridstream_dbt_transform", start_date=datetime(2025, 1, 1), schedule=os.getenv("GRIDSTREAM_DBT_SCHEDULE", "30 12 * * *"),
         catchup=False, max_active_runs=1, dagrun_timeout=timedelta(hours=2),
         tags=["gridstream", "dbt"]) as dag:
    BashOperator(task_id="source_freshness_and_build",
                 retries=1, execution_timeout=timedelta(hours=1),
                 bash_command="dbt source freshness --project-dir /opt/airflow/gridstream/dbt --profiles-dir /opt/airflow/gridstream/dbt && dbt build --project-dir /opt/airflow/gridstream/dbt --profiles-dir /opt/airflow/gridstream/dbt")
