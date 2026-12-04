"""DuckDB connection and schema management."""

from pathlib import Path

import duckdb


def connect(path: Path | str) -> duckdb.DuckDBPyConnection:
    db_path = Path(path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(db_path))
    initialize_schema(connection)
    return connection


def initialize_schema(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute("CREATE SCHEMA IF NOT EXISTS raw")
    connection.execute("CREATE SCHEMA IF NOT EXISTS analytics")
    connection.execute("CREATE SCHEMA IF NOT EXISTS ops")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.caiso_responses (
            request_key VARCHAR PRIMARY KEY,
            source VARCHAR NOT NULL,
            requested_start TIMESTAMPTZ NOT NULL,
            requested_end TIMESTAMPTZ NOT NULL,
            fetched_at TIMESTAMPTZ NOT NULL,
            archive_path VARCHAR NOT NULL,
            sha256 VARCHAR NOT NULL,
            response_bytes BLOB NOT NULL
        )
        """
    )
    connection.execute("""CREATE TABLE IF NOT EXISTS analytics.actual_demand (
        interval_start TIMESTAMPTZ NOT NULL, interval_end TIMESTAMPTZ NOT NULL,
        area VARCHAR NOT NULL, demand_mw DOUBLE NOT NULL, source VARCHAR NOT NULL,
        ingested_at TIMESTAMPTZ NOT NULL, PRIMARY KEY(interval_start, area))""")
    connection.execute("""CREATE TABLE IF NOT EXISTS analytics.wholesale_prices (
        interval_start TIMESTAMPTZ NOT NULL, interval_end TIMESTAMPTZ NOT NULL,
        market_run_id VARCHAR NOT NULL, node VARCHAR NOT NULL, price_type VARCHAR NOT NULL,
        price_per_mwh DOUBLE NOT NULL, source VARCHAR NOT NULL, ingested_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY(interval_start, market_run_id, node, price_type))""")
    connection.execute("""CREATE TABLE IF NOT EXISTS ops.ingestion_metadata (
        dataset VARCHAR NOT NULL, trade_date DATE NOT NULL, status VARCHAR NOT NULL,
        records_processed BIGINT NOT NULL DEFAULT 0, last_success_at TIMESTAMPTZ,
        last_error VARCHAR, PRIMARY KEY(dataset, trade_date))""")
    connection.execute("""CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
        run_id VARCHAR PRIMARY KEY, pipeline VARCHAR NOT NULL, started_at TIMESTAMPTZ NOT NULL,
        finished_at TIMESTAMPTZ, successful_dates VARCHAR NOT NULL DEFAULT '',
        failed_dates VARCHAR NOT NULL DEFAULT '', records_processed BIGINT NOT NULL DEFAULT 0,
        status VARCHAR NOT NULL)""")
    connection.execute("""CREATE TABLE IF NOT EXISTS ops.failed_ingestions (
        dataset VARCHAR NOT NULL, trade_date DATE NOT NULL, failed_at TIMESTAMPTZ NOT NULL,
        error VARCHAR NOT NULL, attempts INTEGER NOT NULL DEFAULT 1,
        PRIMARY KEY(dataset, trade_date))""")
    connection.execute("""CREATE TABLE IF NOT EXISTS ops.quality_results (
        result_id VARCHAR PRIMARY KEY, dataset VARCHAR NOT NULL, trade_date DATE NOT NULL,
        severity VARCHAR NOT NULL, check_name VARCHAR NOT NULL, passed BOOLEAN NOT NULL,
        details VARCHAR NOT NULL, checked_at TIMESTAMPTZ NOT NULL)""")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS analytics.demand_forecast (
            interval_start TIMESTAMPTZ NOT NULL,
            interval_end TIMESTAMPTZ NOT NULL,
            market_run_id VARCHAR NOT NULL,
            area VARCHAR NOT NULL,
            demand_mw DOUBLE NOT NULL,
            source VARCHAR NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (interval_start, market_run_id, area)
        )
        """
    )

