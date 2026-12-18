"""DuckDB connection and schema management."""

from pathlib import Path

import duckdb


def connect(path: Path | str) -> duckdb.DuckDBPyConnection:
    """Open a database and ensure the current GridStream schema exists."""
    return initialize_database(path)


def initialize_database(path: Path | str) -> duckdb.DuckDBPyConnection:
    """Open or create a database and add any missing GridStream schemas/tables.

    Existing tables and rows are preserved. This is safe to call repeatedly and
    is also the supported entry point for upgrading an older database file.
    The returned connection is initialized and owned by the caller.
    """
    db_path = Path(path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(db_path))
    initialize_schema(connection)
    return connection


def initialize_schema(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute("CREATE SCHEMA IF NOT EXISTS raw")
    connection.execute("CREATE SCHEMA IF NOT EXISTS analytics")
    connection.execute("CREATE SCHEMA IF NOT EXISTS ops")
    connection.execute("CREATE SCHEMA IF NOT EXISTS dbt")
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
    connection.execute("""CREATE TABLE IF NOT EXISTS analytics.forecast_runs (
        run_id VARCHAR PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL, area VARCHAR NOT NULL,
        training_start TIMESTAMPTZ NOT NULL, training_end TIMESTAMPTZ NOT NULL,
        evaluation_start TIMESTAMPTZ NOT NULL, evaluation_end TIMESTAMPTZ NOT NULL,
        forecast_start TIMESTAMPTZ NOT NULL, forecast_end TIMESTAMPTZ NOT NULL,
        feature_set VARCHAR NOT NULL, model_metadata VARCHAR NOT NULL)""")
    connection.execute("""CREATE TABLE IF NOT EXISTS analytics.forecast_metrics (
        run_id VARCHAR NOT NULL, model_name VARCHAR NOT NULL, evaluated_intervals INTEGER NOT NULL,
        mae_mw DOUBLE NOT NULL, rmse_mw DOUBLE NOT NULL, wape_percent DOUBLE NOT NULL,
        bias_mw DOUBLE NOT NULL, PRIMARY KEY(run_id, model_name))""")
    connection.execute("""CREATE TABLE IF NOT EXISTS analytics.model_forecasts (
        run_id VARCHAR NOT NULL, model_name VARCHAR NOT NULL, area VARCHAR NOT NULL,
        interval_start TIMESTAMPTZ NOT NULL, horizon_hours INTEGER NOT NULL,
        forecast_kind VARCHAR NOT NULL, forecast_mw DOUBLE NOT NULL, actual_mw DOUBLE,
        PRIMARY KEY(run_id, model_name, interval_start, forecast_kind))""")
    connection.execute("""CREATE TABLE IF NOT EXISTS analytics.market_anomalies (
        dataset VARCHAR NOT NULL, interval_start TIMESTAMPTZ NOT NULL, entity VARCHAR NOT NULL,
        metric VARCHAR NOT NULL, observed_value DOUBLE NOT NULL, seasonal_median DOUBLE NOT NULL,
        robust_z DOUBLE NOT NULL, direction VARCHAR NOT NULL, explanation VARCHAR NOT NULL,
        detected_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY(dataset, interval_start, entity, metric))""")

