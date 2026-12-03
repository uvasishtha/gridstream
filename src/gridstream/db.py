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

