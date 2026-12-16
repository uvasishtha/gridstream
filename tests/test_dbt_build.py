"""Small, deterministic dbt integration using source-shaped DuckDB fixtures."""

import importlib.util
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from gridstream.dashboard_data import actual_demand as dashboard_actual_demand
from gridstream.dashboard_data import hourly_prices as dashboard_hourly_prices
from gridstream.dashboard_data import market_dates, price_nodes, price_volatility
from gridstream.db import initialize_schema


@pytest.mark.skipif(sys.version_info >= (3, 14) or importlib.util.find_spec("dbt") is None,
                    reason="The pinned dbt integration is exercised on Python 3.12 in CI")
def test_dbt_builds_demand_error_and_price_marts(tmp_path, monkeypatch):
    database = tmp_path / "models.duckdb"
    con = duckdb.connect(str(database))
    initialize_schema(con)
    now = datetime.now(UTC)
    rows = []
    actual_rows = []
    price_rows = []
    for hour, forecast, actual, price in ((7, 110.0, 100.0, -2.5), (8, 130.0, 120.0, 12.0)):
        start = datetime(2025, 4, 15, hour, tzinfo=UTC)
        end = start + timedelta(hours=1)
        rows.append((start, end, "DAM", "CA ISO-TAC", forecast, "fixture", now))
        actual_rows.append((start, end, "CA ISO-TAC", actual, "fixture", now))
        price_rows.append((start, end, "DAM", "TH_SP15_GEN-APND", "LMP", price, "fixture", now))
    con.executemany("INSERT INTO analytics.demand_forecast VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
    con.executemany("INSERT INTO analytics.actual_demand VALUES (?, ?, ?, ?, ?, ?)", actual_rows)
    con.executemany("INSERT INTO analytics.wholesale_prices VALUES (?, ?, ?, ?, ?, ?, ?, ?)", price_rows)
    con.close()

    project = Path(__file__).parents[1] / "dbt"
    env = {**os.environ, "GRIDSTREAM_DATABASE": str(database)}
    dbt = shutil.which("dbt")
    assert dbt is not None
    subprocess.run([dbt, "source", "freshness", "--project-dir", str(project),
                    "--profiles-dir", str(project), "--no-use-colors"], check=True, env=env,
                   capture_output=True, text=True)
    subprocess.run([dbt, "build", "--project-dir", str(project),
                    "--profiles-dir", str(project), "--no-use-colors"], check=True, env=env,
                   capture_output=True, text=True)
    con = duckdb.connect(str(database), read_only=True)
    try:
        [mae, rmse] = con.execute("SELECT mae_mw, rmse_mw FROM dbt.mart_forecast_error").fetchone()
        assert mae == 10.0
        assert rmse == pytest.approx(10.0)
        [minimum] = con.execute("SELECT minimum_price_per_mwh FROM dbt.mart_price_trends").fetchone()
        assert minimum == -2.5
        [area] = con.execute("SELECT DISTINCT area FROM dbt.mart_daily_demand").fetchone()
        assert area == "CA ISO-TAC"
        [actual_energy] = con.execute(
            "SELECT energy_mwh FROM dbt.mart_daily_actual_demand"
        ).fetchone()
        assert actual_energy == 220.0
        [daily_wape] = con.execute(
            "SELECT wape_percent FROM dbt.mart_forecast_accuracy"
        ).fetchone()
        assert daily_wape == pytest.approx(100 * 20 / 220)
        [price_stddev] = con.execute(
            "SELECT price_volatility_stddev_per_mwh FROM dbt.mart_price_volatility"
        ).fetchone()
        assert price_stddev == pytest.approx(7.25)
        [hourly_pattern_rows] = con.execute(
            "SELECT count(*) FROM dbt.mart_demand_patterns"
        ).fetchone()
        assert hourly_pattern_rows == 2
    finally:
        con.close()
    assert price_nodes(database) == ["TH_SP15_GEN-APND"]
    assert market_dates(database) == (date(2025, 4, 15), date(2025, 4, 15))
    assert len(dashboard_actual_demand(database, "CA ISO-TAC", date(2025, 4, 15), date(2025, 4, 15))) == 2
    assert len(dashboard_hourly_prices(
        database, "TH_SP15_GEN-APND", date(2025, 4, 15), date(2025, 4, 15)
    )) == 2
    daily_volatility = price_volatility(
        database, "TH_SP15_GEN-APND", date(2025, 4, 15), date(2025, 4, 15)
    )
    assert daily_volatility["price_volatility_stddev_per_mwh"].iloc[0] == pytest.approx(7.25)
    monkeypatch.setenv("GRIDSTREAM_DATABASE", str(database))
    from streamlit.testing.v1 import AppTest

    app_path = Path(__file__).parents[1] / "src" / "gridstream" / "dashboard.py"
    app = AppTest.from_file(str(app_path), default_timeout=30).run()
    assert not app.exception
    assert app.title[0].value == "GridStream"
    assert [tab.label for tab in app.tabs] == [
        "Market overview", "Demand & forecast", "Prices & anomalies", "Data status"
    ]
    assert len(app.get("plotly_chart")) >= 3
