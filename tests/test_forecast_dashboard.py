from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
from streamlit.testing.v1 import AppTest

from gridstream.forecast_dashboard import (
    GREEN,
    ORANGE,
    build_figures,
    build_insights,
    filter_data,
    prepare_data,
)


def test_prepare_data_cleans_invalid_rows_and_builds_pacific_fields():
    raw = pd.DataFrame([
        ("2026-11-15T00:00:00-08:00", "10", "CA ISO-TAC"),
        ("2026-11-15T01:00:00-08:00", "20", "CA ISO-TAC"),
        ("2026-11-15T01:00:00-08:00", "22", "CA ISO-TAC"),
        ("2026-11-16T00:00:00-08:00", "30", "CA ISO-TAC"),
        ("2026-11-16T01:00:00-08:00", "40", "CA ISO-TAC"),
        ("not-a-timestamp", "50", "CA ISO-TAC"),
        ("2026-11-16T02:00:00-08:00", "missing", "CA ISO-TAC"),
        ("2026-11-16T03:00:00-08:00", "99", "PGE-TAC"),
    ], columns=["forecast_timestamp", "forecast_demand_mw", "area"])

    data, dropped = prepare_data(raw)

    assert dropped == 3
    assert len(data) == 4
    assert data["area"].unique().tolist() == ["CA ISO-TAC"]
    assert data["forecast_date"].iloc[0].isoformat() == "2026-11-15"
    assert data["forecast_hour"].tolist() == [0, 1, 0, 1]
    assert data["forecast_demand_mw"].tolist() == [10, 22, 30, 40]


def test_filters_drive_all_dashboard_figures():
    raw = pd.DataFrame([
        ("2026-11-15T00:00:00-08:00", 10, "CA ISO-TAC"),
        ("2026-11-15T01:00:00-08:00", 20, "CA ISO-TAC"),
        ("2026-11-16T00:00:00-08:00", 30, "CA ISO-TAC"),
        ("2026-11-16T01:00:00-08:00", 40, "CA ISO-TAC"),
    ], columns=["forecast_timestamp", "forecast_demand_mw", "area"])
    data, _ = prepare_data(raw)

    selected = filter_data(data, pd.Timestamp("2026-11-16").date(),
                           pd.Timestamp("2026-11-16").date(), (1, 1))
    line, hourly, daily, weekday_weekend = build_figures(selected)

    assert selected["forecast_demand_mw"].tolist() == [40]
    assert len(line.data[0].x) == 1
    assert list(hourly.data[0].x) == ["1 AM"]
    assert list(daily.data[0].x) == [pd.Timestamp("2026-11-16").date()]
    assert list(weekday_weekend.data[0].x) == ["Weekday", "Weekend"]
    assert next(iter(weekday_weekend.data[0].y)) == 40


def test_chart_labels_and_hover_values_are_formatted():
    raw = pd.DataFrame([
        ("2026-11-15T00:00:00-08:00", 1234.5, "CA ISO-TAC"),
        ("2026-11-16T01:00:00-08:00", 2345.67, "CA ISO-TAC"),
    ], columns=["forecast_timestamp", "forecast_demand_mw", "area"])
    data, _ = prepare_data(raw)
    line, hourly, daily, weekday_weekend = build_figures(data)

    assert line.layout.title.text == "CAISO Electricity Demand Forecast"
    assert line.layout.xaxis.title.text == "Date and Time (Pacific)"
    assert line.layout.yaxis.title.text == "Forecast Demand (MW)"
    assert "%A, %B %d, %Y %I:%M %p" in line.data[0].hovertemplate
    assert "%{y:,.2f}" in line.data[0].hovertemplate
    assert line.layout.xaxis.tickformat == "%b %d"
    assert line.layout.showlegend is False

    assert hourly.layout.title.text == "Average Demand by Hour of Day"
    assert hourly.layout.xaxis.title.text == "Hour of Day (Pacific)"
    assert hourly.layout.yaxis.title.text == "Average Forecast Demand (MW)"
    assert list(hourly.data[0].x) == ["12 AM", "1 AM"]
    assert "%{y:,.2f}" in hourly.data[0].hovertemplate
    assert list(hourly.data[0].marker.color) == [GREEN, ORANGE]

    assert daily.layout.title.text == "Daily Peak Electricity Demand"
    assert daily.layout.xaxis.title.text == "Date"
    assert daily.layout.yaxis.title.text == "Peak Forecast Demand (MW)"
    assert "%B %d, %Y" in daily.data[0].hovertemplate
    assert "%{y:,.2f}" in daily.data[0].hovertemplate

    assert weekday_weekend.layout.title.text == "Weekday vs. Weekend Demand"
    assert weekday_weekend.layout.xaxis.title.text == "Day Type"
    assert weekday_weekend.layout.yaxis.title.text == "Average Forecast Demand (MW)"
    assert all("MW" in label for label in weekday_weekend.data[0].text)


def test_insights_summarize_peak_day_hour_and_weekend_split():
    raw = pd.DataFrame([
        ("2026-11-15T00:00:00-08:00", 100, "CA ISO-TAC"),
        ("2026-11-15T01:00:00-08:00", 200, "CA ISO-TAC"),
        ("2026-11-16T00:00:00-08:00", 300, "CA ISO-TAC"),
        ("2026-11-16T01:00:00-08:00", 400, "CA ISO-TAC"),
    ], columns=["forecast_timestamp", "forecast_demand_mw", "area"])
    data, _ = prepare_data(raw)

    insights = build_insights(data)

    assert insights[0] == {
        "label": "Highest-demand day", "value": "Nov 16, 2026", "detail": "Daily peak · 400.00 MW",
    }
    assert insights[1] == {
        "label": "Peak average hour", "value": "1 AM", "detail": "Average · 300.00 MW",
    }
    assert insights[2]["value"] == "Weekday +133.3%"
    assert insights[2]["detail"] == "Weekday 350.00 MW · Weekend 150.00 MW"


def test_empty_filter_returns_empty_figures_without_errors():
    raw = pd.DataFrame([
        ("2026-11-16T00:00:00-08:00", 30, "CA ISO-TAC"),
    ], columns=["forecast_timestamp", "forecast_demand_mw", "area"])
    data, _ = prepare_data(raw)
    selected = filter_data(data, pd.Timestamp("2026-11-17").date(),
                           pd.Timestamp("2026-11-17").date(), (0, 23))

    figures = build_figures(selected)

    assert len(figures) == 4
    assert all(not figure.data for figure in figures)
    assert all(figure.layout.annotations for figure in figures)


def test_streamlit_dashboard_renders_and_filters_all_charts():
    app_path = Path(__file__).parents[1] / "src" / "gridstream" / "forecast_dashboard.py"
    app = AppTest.from_file(str(app_path), default_timeout=30).run()

    assert not app.exception
    assert [(metric.label, metric.value) for metric in app.metric][-1] == ("Observations", "720")
    assert len(app.get("plotly_chart")) == 4
    assert any("Signals in the selected window" in item.value for item in app.markdown)

    app.date_input[0].set_value((date(2026, 11, 16), date(2026, 11, 16)))
    app.slider[0].set_value((17, 19))
    app.run()

    assert not app.exception
    assert [(metric.label, metric.value) for metric in app.metric][-1] == ("Observations", "3")
    assert len(app.get("plotly_chart")) == 4
