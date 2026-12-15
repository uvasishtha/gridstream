"""Build documented analytical models after the ingestion window."""

import os
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

from airflow import DAG

with DAG("gridstream_dbt_transform", start_date=datetime(2025, 1, 1), schedule=os.getenv("GRIDSTREAM_DBT_SCHEDULE", "30 12 * * *"),
         catchup=False, max_active_runs=1, dagrun_timeout=timedelta(hours=2),
         tags=["gridstream", "dbt"]) as dag:
    DockerOperator(
        task_id="source_freshness_and_build",
        image="gridstream-dbt:local",
        command=[
            "dbt --log-path /tmp/dbt-logs source freshness --project-dir /opt/airflow/gridstream/dbt --profiles-dir /opt/airflow/gridstream/dbt && dbt --log-path /tmp/dbt-logs build --project-dir /opt/airflow/gridstream/dbt --profiles-dir /opt/airflow/gridstream/dbt"
        ],
        entrypoint=["/bin/sh", "-c"],
        docker_url="unix://var/run/docker.sock",
        user="50000:0",
        auto_remove="success",
        mount_tmp_dir=False,
        mounts=[
            Mount(
                source="gridstream_gridstream-data",
                target="/opt/airflow/gridstream/data",
                type="volume",
            )
        ],
        environment={
            "GRIDSTREAM_DATABASE": "/opt/airflow/gridstream/data/gridstream.duckdb",
            "DBT_PROFILES_DIR": "/opt/airflow/gridstream/dbt",
        },
        retries=1,
        execution_timeout=timedelta(hours=1),
    )
