from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta

import duckdb
import numpy as np
import pandas as pd
import pytest

from gridstream.anomalies import detect_all_anomalies, detect_anomalies
from gridstream.db import initialize_schema
from gridstream.forecasting import build_features, run_forecast


def test_forecast_features_use_only_prior_observations():
    index = pd.date_range("2025-01-01", periods=24 * 10, freq="h", tz="UTC")
    demand = pd.Series(np.arange(len(index), dtype=float), index=index)
    features, targets = build_features(demand)
    timestamp = index[24 * 8]
    assert features.loc[timestamp, "lag_24_mw"] == demand.loc[timestamp - pd.Timedelta(hours=24)]
    assert features.loc[timestamp, "lag_168_mw"] == demand.loc[timestamp - pd.Timedelta(hours=168)]
    assert features.loc[timestamp, "mean_previous_24h_mw"] == pytest.approx(
        demand.loc[timestamp - pd.Timedelta(hours=24):timestamp - pd.Timedelta(hours=1)].mean()
    )
    changed_future = demand.copy()
    changed_future.loc[timestamp:] += 1_000_000
    changed_features, _ = build_features(changed_future)
    pd.testing.assert_series_equal(features.loc[timestamp], changed_features.loc[timestamp])
    assert targets.loc[timestamp] != changed_future.loc[timestamp]


def test_forecast_evaluation_and_future_runs_persist_to_duckdb(tmp_path):
    database = tmp_path / "forecast.duckdb"
    con = duckdb.connect(str(database))
    initialize_schema(con)
    now = datetime.now(UTC)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    rows = []
    for hour in range(24 * 35):
        timestamp = start + timedelta(hours=hour)
        demand = 15_000 + 1_200 * math.sin(2 * math.pi * hour / 24) + 350 * math.sin(
            2 * math.pi * hour / 168
        ) + 30 * math.sin(hour / 4)
        rows.append((timestamp, timestamp + timedelta(hours=1), "CA ISO-TAC", demand, "fixture", now))
    con.executemany("INSERT INTO analytics.actual_demand VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.close()

    summary = run_forecast(database, evaluation_days=2, forecast_hours=24, minimum_training_rows=100)
    assert summary.future_forecasts == 24
    assert set(summary.metrics) == {"seasonal_naive_168h", "random_forest"}
    for metrics in summary.metrics.values():
        assert metrics["evaluated_intervals"] == 48
        assert math.isfinite(metrics["mae_mw"])
        assert math.isfinite(metrics["rmse_mw"])
        assert math.isfinite(metrics["wape_percent"])
        assert math.isfinite(metrics["bias_mw"])

    con = duckdb.connect(str(database))
    con.execute(
        "UPDATE analytics.actual_demand SET demand_mw = demand_mw + 2_000 "
        "WHERE interval_start >= ?",
        [datetime.fromisoformat(summary.evaluation_start)],
    )
    con.close()
    revised_summary = run_forecast(
        database, evaluation_days=2, forecast_hours=24, minimum_training_rows=100
    )

    con = duckdb.connect(str(database), read_only=True)
    try:
        [run_count] = con.execute("SELECT count(*) FROM analytics.forecast_runs").fetchone()
        [metadata_json] = con.execute(
            "SELECT model_metadata FROM analytics.forecast_runs WHERE run_id=?", [summary.run_id]
        ).fetchone()
        [metric_count] = con.execute(
            "SELECT count(*) FROM analytics.forecast_metrics WHERE run_id = ?", [summary.run_id]
        ).fetchone()
        [future_count] = con.execute(
            "SELECT count(*) FROM analytics.model_forecasts WHERE run_id = ? AND forecast_kind='future'",
            [summary.run_id],
        ).fetchone()
        assert run_count == 2
        model_metadata = json.loads(metadata_json)
        assert model_metadata["training_windows"]["evaluation_end"] < model_metadata["training_windows"]["future_end"]
        assert metric_count == 2
        assert future_count == 48
        assert con.execute(
            "SELECT min(interval_start) FROM analytics.model_forecasts "
            "WHERE run_id=? AND forecast_kind='future'", [summary.run_id]
        ).fetchone()[0].astimezone(UTC).isoformat().startswith("2025-02-05")
        first_holdout_predictions = con.execute(
            "SELECT model_name, interval_start, forecast_mw FROM analytics.model_forecasts "
            "WHERE run_id=? AND forecast_kind='evaluation' ORDER BY model_name, interval_start",
            [summary.run_id],
        ).fetchall()
        revised_holdout_predictions = con.execute(
            "SELECT model_name, interval_start, forecast_mw FROM analytics.model_forecasts "
            "WHERE run_id=? AND forecast_kind='evaluation' ORDER BY model_name, interval_start",
            [revised_summary.run_id],
        ).fetchall()
        assert len(first_holdout_predictions) == len(revised_holdout_predictions) == 96
        for first, revised in zip(first_holdout_predictions, revised_holdout_predictions, strict=True):
            assert first[:2] == revised[:2]
            assert first[2] == pytest.approx(revised[2], abs=1e-8)
        [changed_actuals] = con.execute(
            "SELECT count(DISTINCT interval_start) FROM analytics.model_forecasts "
            "WHERE run_id=? AND forecast_kind='evaluation' AND actual_mw >= 0",
            [revised_summary.run_id],
        ).fetchone()
        assert changed_actuals == 48
    finally:
        con.close()


@pytest.mark.parametrize(
    ("dataset", "values", "entity", "metric", "expected_direction"),
    [
        ("wholesale_prices", [100, 101, 99, 100, -200], "TH_SP15_GEN-APND|LMP", "price_per_mwh", "low"),
        ("actual_demand", [15_000, 15_100, 14_900, 15_000, 18_000], "CA ISO-TAC", "demand_mw", "high"),
    ],
)
def test_anomalies_compare_with_prior_same_local_hour_and_are_idempotent(
    tmp_path, dataset, values, entity, metric, expected_direction
):
    database = tmp_path / "anomalies.duckdb"
    con = duckdb.connect(str(database))
    initialize_schema(con)
    now = datetime.now(UTC)
    start = datetime(2025, 1, 6, 16, tzinfo=UTC)
    for week, value in enumerate(values):
        interval = start + timedelta(days=7 * week)
        if dataset == "actual_demand":
            con.execute(
                "INSERT INTO analytics.actual_demand VALUES (?, ?, ?, ?, ?, ?)",
                [interval, interval + timedelta(hours=1), entity, value, "fixture", now],
            )
        else:
            con.execute(
                "INSERT INTO analytics.wholesale_prices VALUES (?, ?, 'DAM', ?, 'LMP', ?, 'fixture', ?)",
                [interval, interval + timedelta(hours=1), "TH_SP15_GEN-APND", value, now],
            )
    con.close()

    first = detect_anomalies(database, dataset)
    second = detect_anomalies(database, dataset)
    assert first.observations == 5
    assert first.evaluated == 1
    assert first.anomalies == second.anomalies == 1
    con = duckdb.connect(str(database), read_only=True)
    try:
        anomaly = con.execute(
            "SELECT entity, metric, observed_value, direction, explanation "
            "FROM analytics.market_anomalies"
        ).fetchone()
        [count] = con.execute("SELECT count(*) FROM analytics.market_anomalies").fetchone()
    finally:
        con.close()
    assert anomaly[0:2] == (entity, metric)
    assert anomaly[3] == expected_direction
    assert "4 prior values" in anomaly[4]
    assert count == 1


def test_anomaly_detection_requires_real_history(tmp_path):
    database = tmp_path / "empty.duckdb"
    con = duckdb.connect(str(database))
    initialize_schema(con)
    con.close()
    with pytest.raises(ValueError, match="No observations"):
        detect_anomalies(database, "wholesale_prices")


def test_detect_all_reports_missing_source_without_discarding_available_results(tmp_path):
    database = tmp_path / "partial-sources.duckdb"
    con = duckdb.connect(str(database))
    initialize_schema(con)
    now = datetime.now(UTC)
    start = datetime(2025, 1, 6, 16, tzinfo=UTC)
    rows = [
        (start + timedelta(days=7 * week), start + timedelta(days=7 * week + 1),
         "CA ISO-TAC", value, "fixture", now)
        for week, value in enumerate((15_000, 15_100, 14_900, 15_000, 18_000))
    ]
    con.executemany("INSERT INTO analytics.actual_demand VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.close()

    summaries = detect_all_anomalies(database)

    assert [(item.dataset, item.observations, item.anomalies) for item in summaries] == [
        ("actual_demand", 5, 1), ("wholesale_prices", 0, 0)
    ]
