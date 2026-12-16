from __future__ import annotations

from pathlib import Path

import duckdb
from streamlit.testing.v1 import AppTest

from gridstream.db import initialize_schema


def test_dashboard_shows_actionable_empty_state(tmp_path, monkeypatch):
    database = tmp_path / "new-project.duckdb"
    monkeypatch.setenv("GRIDSTREAM_DATABASE", str(database))
    app_path = Path(__file__).parents[1] / "src" / "gridstream" / "dashboard.py"

    app = AppTest.from_file(str(app_path), default_timeout=20).run()

    assert not app.exception
    assert any("does not generate sample market data" in item.value for item in app.warning)
    assert any("gridstream backfill" in item.value for item in app.code)


def test_dashboard_renders_dbts_and_persisted_outputs(tmp_path, monkeypatch):
    database = tmp_path / "empty-analytics.duckdb"
    con = duckdb.connect(str(database))
    initialize_schema(con)
    con.close()
    monkeypatch.setenv("GRIDSTREAM_DATABASE", str(database))
    app_path = Path(__file__).parents[1] / "src" / "gridstream" / "dashboard.py"

    app = AppTest.from_file(str(app_path), default_timeout=20).run()

    assert not app.exception
    assert any("The analytical tables are not ready yet" in item.value for item in app.warning)
    assert any("dbt.mart_hourly_actual_demand" in item.value for item in app.caption)
