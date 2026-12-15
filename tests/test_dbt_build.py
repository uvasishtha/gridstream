"""Small, deterministic dbt integration using source-shaped DuckDB fixtures."""

import importlib.util
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from gridstream.db import initialize_schema


@pytest.mark.skipif(sys.version_info >= (3, 14) or importlib.util.find_spec("dbt") is None,
                    reason="The pinned dbt integration is exercised on Python 3.12 in CI")
def test_dbt_builds_demand_error_and_price_marts(tmp_path):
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
    finally:
        con.close()
