"""DuckDB query helpers shared by the GridStream dashboard and its tests."""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd

SAFE_RELATION = re.compile(r"^[a-z_][a-z0-9_]*$")


def _connect(database_path: Path | str) -> duckdb.DuckDBPyConnection:
    path = Path(database_path)
    if not path.is_file():
        raise FileNotFoundError(f"DuckDB database not found: {path}")
    return duckdb.connect(str(path), read_only=True)


def available_relations(database_path: Path | str) -> set[str]:
    con = _connect(database_path)
    try:
        return {
            f"{schema}.{name}"
            for schema, name in con.execute(
                "SELECT table_schema, table_name FROM information_schema.tables"
            ).fetchall()
        }
    finally:
        con.close()


def _query(
    database_path: Path | str,
    relation: str,
    select: str,
    filters: str = "",
    parameters: tuple[object, ...] = (),
) -> pd.DataFrame:
    if not SAFE_RELATION.fullmatch(relation.replace(".", "_")):
        raise ValueError("Invalid DuckDB relation name")
    con = _connect(database_path)
    try:
        cursor = con.execute(f"SELECT {select} FROM {relation} {filters}", list(parameters))
        columns = [description[0] for description in cursor.description]
        return pd.DataFrame(cursor.fetchall(), columns=columns)
    finally:
        con.close()


def demand_areas(database_path: Path | str) -> list[str]:
    frame = _query(database_path, "dbt.mart_hourly_actual_demand", "DISTINCT area", "ORDER BY area")
    return frame["area"].tolist()


def price_nodes(database_path: Path | str) -> list[str]:
    frame = _query(
        database_path, "dbt.mart_hourly_prices", "DISTINCT node",
        "WHERE market_run_id = 'DAM' AND price_type = 'LMP' ORDER BY node"
    )
    return frame["node"].tolist()


def market_dates(database_path: Path | str) -> tuple[date, date]:
    frame = _query(
        database_path,
        "dbt.mart_hourly_actual_demand",
        "min(trade_date) AS first_date, max(trade_date) AS last_date",
    )
    first, last = frame.iloc[0].tolist()
    return pd.Timestamp(first).date(), pd.Timestamp(last).date()


def actual_demand(
    database_path: Path | str, area: str, start: date, end: date
) -> pd.DataFrame:
    return _query(
        database_path,
        "dbt.mart_hourly_actual_demand",
        "interval_start, trade_date, area, demand_mw, local_hour, local_day_of_week",
        "WHERE area = ? AND trade_date BETWEEN ? AND ? ORDER BY interval_start",
        (area, start, end),
    )


def forecast_accuracy(
    database_path: Path | str, area: str, start: date, end: date
) -> pd.DataFrame:
    return _query(
        database_path,
        "dbt.mart_forecast_accuracy",
        "trade_date, area, matched_intervals, mae_mw, rmse_mw, bias_mw, wape_percent",
        "WHERE area = ? AND trade_date BETWEEN ? AND ? ORDER BY trade_date",
        (area, start, end),
    )


def hourly_prices(
    database_path: Path | str, node: str, start: date, end: date
) -> pd.DataFrame:
    return _query(
        database_path,
        "dbt.mart_hourly_prices",
        "interval_start, trade_date, node, price_type, price_per_mwh, change_from_previous_interval",
        "WHERE market_run_id = 'DAM' AND price_type = 'LMP' AND node = ? "
        "AND trade_date BETWEEN ? AND ? "
        "ORDER BY interval_start",
        (node, start, end),
    )


def price_volatility(
    database_path: Path | str, node: str, start: date, end: date
) -> pd.DataFrame:
    return _query(
        database_path,
        "dbt.mart_price_volatility",
        "trade_date, hourly_intervals, average_price_per_mwh, minimum_price_per_mwh, "
        "maximum_price_per_mwh, price_volatility_stddev_per_mwh, "
        "largest_hourly_price_change_per_mwh, large_hourly_changes",
        "WHERE market_run_id = 'DAM' AND price_type = 'LMP' AND node = ? "
        "AND trade_date BETWEEN ? AND ? ORDER BY trade_date",
        (node, start, end),
    )


def forecast_run_ids(database_path: Path | str) -> pd.DataFrame:
    return _query(
        database_path,
        "analytics.forecast_runs",
        "run_id, created_at, area, evaluation_start, evaluation_end, forecast_start, forecast_end",
        "ORDER BY created_at DESC",
    )


def forecast_run_metrics(database_path: Path | str, run_id: str) -> pd.DataFrame:
    return _query(
        database_path,
        "analytics.forecast_metrics",
        "model_name, evaluated_intervals, mae_mw, rmse_mw, wape_percent, bias_mw",
        "WHERE run_id = ? ORDER BY model_name",
        (run_id,),
    )


def forecast_values(database_path: Path | str, run_id: str, forecast_kind: str) -> pd.DataFrame:
    if forecast_kind not in {"future", "evaluation"}:
        raise ValueError("forecast_kind must be future or evaluation")
    return _query(
        database_path,
        "analytics.model_forecasts",
        "model_name, interval_start, horizon_hours, forecast_kind, forecast_mw, actual_mw",
        "WHERE run_id = ? AND forecast_kind = ? ORDER BY interval_start, model_name",
        (run_id, forecast_kind),
    )


def anomalies(
    database_path: Path | str, dataset: str, start: date, end: date, entity: str | None = None
) -> pd.DataFrame:
    if dataset not in {"actual_demand", "wholesale_prices"}:
        raise ValueError("Unsupported anomaly dataset")
    filters = "WHERE dataset = ? AND CAST(interval_start AT TIME ZONE 'America/Los_Angeles' AS DATE) BETWEEN ? AND ?"
    parameters: tuple[object, ...] = (dataset, start, end)
    if entity is not None:
        filters += " AND entity = ?"
        parameters += (entity,)
    return _query(
        database_path,
        "analytics.market_anomalies",
        "interval_start, entity, metric, observed_value, seasonal_median, robust_z, direction, explanation",
        filters + " ORDER BY interval_start DESC",
        parameters,
    )
