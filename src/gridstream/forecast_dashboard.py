"""CSV-backed interactive dashboard for the CAISO demand forecast export."""

from __future__ import annotations

import math
import os
from datetime import date
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

PACIFIC = "America/Los_Angeles"
AREA = "CA ISO-TAC"
GREEN = "#b8f34a"
ORANGE = "#ff9a52"
INK = "#101512"
PANEL = "#171e1a"
GRID = "#2d3731"
TEXT = "#e7ece8"
MUTED = "#aab4ad"


def _default_csv_path() -> Path:
    return Path(os.environ.get(
        "GRIDSTREAM_FORECAST_CSV",
        Path(__file__).resolve().parents[2] / "caiso_demand_forecast.csv",
    )).expanduser()


def prepare_data(raw: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Validate the expected columns and return clean CA ISO-TAC observations."""
    required = {"forecast_timestamp", "forecast_demand_mw", "area"}
    missing = required - set(raw.columns)
    if missing:
        raise ValueError(f"CSV is missing required columns: {', '.join(sorted(missing))}")

    data = raw.loc[raw["area"] == AREA].copy()
    original_rows = len(data)
    data["forecast_timestamp"] = pd.to_datetime(
        data["forecast_timestamp"], errors="coerce", utc=True
    ).dt.tz_convert(PACIFIC)
    data["forecast_demand_mw"] = pd.to_numeric(data["forecast_demand_mw"], errors="coerce")
    data = data.dropna(subset=["forecast_timestamp", "forecast_demand_mw"])
    data = data.loc[data["forecast_demand_mw"].map(math.isfinite)
                    & data["forecast_demand_mw"].ge(0)]
    data = data.drop_duplicates(subset=["forecast_timestamp"], keep="last")
    dropped_rows = original_rows - len(data)
    data["forecast_date"] = data["forecast_timestamp"].dt.date
    data["forecast_hour"] = data["forecast_timestamp"].dt.hour
    data = data.sort_values("forecast_timestamp").reset_index(drop=True)
    return data, dropped_rows


def filter_data(
    data: pd.DataFrame,
    start: date,
    end: date,
    hours: tuple[int, int] = (0, 23),
) -> pd.DataFrame:
    """Apply inclusive Pacific date and hour filters to all dashboard visuals."""
    mask = data["forecast_date"].between(start, end)
    mask &= data["forecast_hour"].between(hours[0], hours[1])
    return data.loc[mask].copy()


def _empty_figure(title: str) -> go.Figure:
    figure = go.Figure()
    figure.add_annotation(text="No observations for this selection", showarrow=False,
                          font={"color": MUTED, "size": 14})
    figure.update_layout(title=title)
    return _style_figure(figure)


def _style_figure(figure: go.Figure) -> go.Figure:
    figure.update_layout(
        template="plotly_dark",
        paper_bgcolor=PANEL,
        plot_bgcolor=PANEL,
        font={"family": "Inter, Aptos, sans-serif", "color": TEXT, "size": 13},
        margin={"l": 64, "r": 28, "t": 68, "b": 58},
        title={"font": {"size": 18, "color": TEXT}, "x": 0.02, "xanchor": "left"},
        hoverlabel={"bgcolor": "#202923", "bordercolor": GRID,
                    "font": {"color": "#f4f7f4", "size": 13}},
        xaxis={"gridcolor": GRID, "zerolinecolor": GRID, "tickfont": {"size": 12},
               "title_font": {"size": 13}},
        yaxis={"gridcolor": GRID, "zerolinecolor": GRID, "tickfont": {"size": 12},
               "title_font": {"size": 13}, "tickformat": ",.0f"},
        showlegend=False,
    )
    return figure


def build_figures(data: pd.DataFrame) -> tuple[go.Figure, go.Figure, go.Figure, go.Figure]:
    """Build time-series, hourly, daily peak, and weekday/weekend figures."""
    if data.empty:
        return tuple(_empty_figure(title) for title in (
            "CAISO Electricity Demand Forecast", "Average Demand by Hour of Day",
            "Daily Peak Electricity Demand", "Weekday vs. Weekend Demand",
        ))

    line = go.Figure(go.Scatter(
        x=data["forecast_timestamp"], y=data["forecast_demand_mw"],
        mode="lines", name="Forecast demand", showlegend=False,
        line={"color": GREEN, "width": 2},
        hovertemplate=("%{x|%A, %B %d, %Y %I:%M %p}<br>"
                       "Forecast Demand: %{y:,.2f} MW<extra></extra>"),
    ))
    line.update_layout(title="CAISO Electricity Demand Forecast", hovermode="x unified",
                       xaxis_title="Date and Time (Pacific)",
                       yaxis_title="Forecast Demand (MW)")
    line.update_xaxes(tickformat="%b %d")

    hourly = data.groupby("forecast_hour", as_index=False)["forecast_demand_mw"].mean()
    peak_hour = int(hourly.loc[hourly["forecast_demand_mw"].idxmax(), "forecast_hour"])
    hour_labels = [f"{hour % 12 or 12} {'AM' if hour < 12 else 'PM'}"
                   for hour in hourly["forecast_hour"]]
    peak_hour_label = f"{peak_hour % 12 or 12} {'AM' if peak_hour < 12 else 'PM'}"
    bar = go.Figure(go.Bar(
        x=hour_labels, y=hourly["forecast_demand_mw"],
        marker_color=[ORANGE if hour == peak_hour else GREEN for hour in hourly["forecast_hour"]],
        text=[f"Peak · {peak_hour_label}" if hour == peak_hour else ""
              for hour in hourly["forecast_hour"]],
        textposition="outside", cliponaxis=False, showlegend=False,
        hovertemplate="%{x}<br>Average Demand: %{y:,.2f} MW<extra></extra>",
    ))
    bar.update_layout(title="Average Demand by Hour of Day",
                      xaxis_title="Hour of Day (Pacific)",
                      yaxis_title="Average Forecast Demand (MW)")

    daily = data.groupby("forecast_date", as_index=False)["forecast_demand_mw"].max()
    peaks = go.Figure(go.Scatter(
        x=daily["forecast_date"], y=daily["forecast_demand_mw"],
        mode="lines+markers", name="Daily peak", showlegend=False,
        line={"color": ORANGE, "width": 2},
        marker={"color": ORANGE, "size": 6},
        hovertemplate="%{x|%B %d, %Y}<br>Peak Demand: %{y:,.2f} MW<extra></extra>",
    ))
    peaks.update_layout(title="Daily Peak Electricity Demand", xaxis_title="Date",
                        yaxis_title="Peak Forecast Demand (MW)")
    peaks.update_xaxes(tickformat="%b %d")

    weekday_data = data.assign(
        day_type=data["forecast_timestamp"].dt.day_of_week.map(
            lambda day: "Weekend" if day >= 5 else "Weekday"
        )
    )
    means = weekday_data.groupby("day_type")["forecast_demand_mw"].mean().reindex(["Weekday", "Weekend"])
    comparison = go.Figure(go.Bar(
        x=means.index, y=means.values,
        marker_color=[GREEN, ORANGE],
        text=[f"{value:,.2f} MW" if pd.notna(value) else "" for value in means.values],
        textposition="outside", cliponaxis=False, showlegend=False,
        hovertemplate="%{x}<br>Average Forecast Demand: %{y:,.2f} MW<extra></extra>",
    ))
    comparison.update_layout(title="Weekday vs. Weekend Demand", xaxis_title="Day Type",
                             yaxis_title="Average Forecast Demand (MW)")

    return tuple(_style_figure(figure) for figure in (line, bar, peaks, comparison))


def build_insights(data: pd.DataFrame) -> tuple[dict[str, str], ...]:
    """Summarize the highest day, average peak hour, and weekday/weekend split."""
    if data.empty:
        return ()

    daily = data.groupby("forecast_date")["forecast_demand_mw"].max()
    highest_date = daily.idxmax()
    highest_value = float(daily.loc[highest_date])

    hourly = data.groupby("forecast_hour")["forecast_demand_mw"].mean()
    peak_hour = int(hourly.idxmax())
    peak_hour_label = f"{peak_hour % 12 or 12} {'AM' if peak_hour < 12 else 'PM'}"

    weekday = data.loc[data["forecast_timestamp"].dt.day_of_week < 5, "forecast_demand_mw"]
    weekend = data.loc[data["forecast_timestamp"].dt.day_of_week >= 5, "forecast_demand_mw"]
    if weekday.empty or weekend.empty:
        comparison = {
            "label": "Weekday / weekend split",
            "value": "Not enough data",
            "detail": "Select dates that include both weekdays and weekends.",
        }
    else:
        weekday_mean = float(weekday.mean())
        weekend_mean = float(weekend.mean())
        difference = weekend_mean - weekday_mean
        if abs(difference) < 0.005:
            comparison_value = "Similar average demand"
        else:
            higher = "Weekend" if difference > 0 else "Weekday"
            lower_mean = min(weekday_mean, weekend_mean)
            comparison_value = (f"{higher} +{abs(difference) / lower_mean:.1%}"
                                if lower_mean > 0 else f"{higher} higher")
        comparison = {
            "label": "Weekday / weekend split",
            "value": comparison_value,
            "detail": f"Weekday {weekday_mean:,.2f} MW · Weekend {weekend_mean:,.2f} MW",
        }

    return (
        {"label": "Highest-demand day", "value": highest_date.strftime("%b %d, %Y"),
         "detail": f"Daily peak · {highest_value:,.2f} MW"},
        {"label": "Peak average hour", "value": peak_hour_label,
         "detail": f"Average · {float(hourly.loc[peak_hour]):,.2f} MW"},
        comparison,
    )


def _load_csv(path: Path) -> tuple[pd.DataFrame, int]:
    raw = pd.read_csv(path)
    return prepare_data(raw)


def main() -> None:
    st.set_page_config(page_title="GridStream · Demand Intelligence", page_icon="⚡", layout="wide")
    st.markdown("""
    <style>
    :root { color-scheme: dark; }
    .stApp { background: #101512; color: #edf2ed; }
    [data-testid="stSidebar"] { background: #141b17; border-right: 1px solid #2d3731; }
    [data-testid="stMetric"] { background: #171e1a; border: 1px solid #2d3731;
        border-radius: 10px; padding: 16px 18px; }
    [data-testid="stMetricLabel"] { color: #aab4ad; }
    [data-testid="stMetricValue"] { color: #b8f34a; font-weight: 650; }
    .eyebrow { color: #b8f34a; font: 600 11px Inter, Aptos, sans-serif;
        letter-spacing: .18em; text-transform: uppercase; }
    .hero { border-bottom: 1px solid #2d3731; padding: 8px 0 20px; margin-bottom: 18px; }
    .hero h1 { margin: 5px 0; font-size: clamp(2rem, 4vw, 3rem); letter-spacing: -.04em; }
    .hero p { color: #aab4ad; margin: 0; }
    .insights-heading { color: #aab4ad; font: 600 11px Inter, Aptos, sans-serif;
        letter-spacing: .14em; text-transform: uppercase; margin: 22px 0 9px; }
    .insight-card { background: #171e1a; border: 1px solid #2d3731; border-top: 2px solid #b8f34a;
        border-radius: 9px; padding: 13px 16px 15px; min-height: 108px; }
    .insight-card.orange { border-top-color: #ff9a52; }
    .insight-label { color: #aab4ad; font: 600 11px Inter, Aptos, sans-serif;
        letter-spacing: .08em; text-transform: uppercase; }
    .insight-value { color: #edf2ed; font-size: 19px; font-weight: 650; margin-top: 8px; }
    .insight-detail { color: #aab4ad; font-size: 12px; margin-top: 4px; }
    div[data-testid="stPlotlyChart"] { border: 1px solid #2d3731; border-radius: 10px;
        overflow: hidden; }
    </style>
    """, unsafe_allow_html=True)

    path = _default_csv_path()
    st.markdown(
        '<div class="hero"><div class="eyebrow">GridStream / Energy intelligence</div>'
        '<h1>Demand outlook</h1><p>CA ISO-TAC day-ahead forecast · California local time</p></div>',
        unsafe_allow_html=True,
    )
    if not path.is_file():
        st.error(f"Forecast CSV not found: {path}")
        st.caption("Place caiso_demand_forecast.csv in the project root or set GRIDSTREAM_FORECAST_CSV.")
        return
    try:
        data, dropped_rows = _load_csv(path)
    except (OSError, UnicodeError, pd.errors.ParserError, ValueError) as error:
        st.error(f"Unable to read a valid forecast dataset: {error}")
        return
    if data.empty:
        st.warning("The CSV has no valid CA ISO-TAC forecast observations.")
        return
    if dropped_rows:
        st.warning(f"Skipped {dropped_rows:,} invalid or duplicate CA ISO-TAC rows.")

    first_date = data["forecast_date"].min()
    last_date = data["forecast_date"].max()
    with st.sidebar:
        st.markdown('<div class="eyebrow">Explore the load curve</div>', unsafe_allow_html=True)
        selected_dates = st.date_input(
            "Date range", value=(first_date, last_date), min_value=first_date, max_value=last_date,
            help="Dates use America/Los_Angeles trade time.",
        )
        selected_hours = st.slider("Hour of day", min_value=0, max_value=23, value=(0, 23),
                                   help="Inclusive Pacific local hours; all charts follow this filter.")
        st.caption(f"Source file · `{path.name}`")

    if not isinstance(selected_dates, (tuple, list)) or len(selected_dates) != 2:
        st.info("Select both a start and end date to view the dashboard.")
        return
    start, end = selected_dates
    if start > end:
        st.error("The start date must be on or before the end date.")
        return
    filtered = filter_data(data, start, end, selected_hours)
    if filtered.empty:
        st.info("No observations match the selected date and hour filters.")

    average = filtered["forecast_demand_mw"].mean() if not filtered.empty else None
    peak = filtered["forecast_demand_mw"].max() if not filtered.empty else None
    minimum = filtered["forecast_demand_mw"].min() if not filtered.empty else None
    kpis = st.columns(4)
    kpis[0].metric("Average forecast", f"{average:,.0f} MW" if average is not None else "—")
    kpis[1].metric("Peak forecast", f"{peak:,.0f} MW" if peak is not None else "—")
    kpis[2].metric("Minimum forecast", f"{minimum:,.0f} MW" if minimum is not None else "—")
    kpis[3].metric("Observations", f"{len(filtered):,}")
    if not filtered.empty:
        st.markdown('<div class="insights-heading">Signals in the selected window</div>',
                    unsafe_allow_html=True)
        insight_columns = st.columns(3)
        for index, item in enumerate(build_insights(filtered)):
            tone = "orange" if index == 0 else ""
            with insight_columns[index]:
                st.markdown(
                    f'<div class="insight-card {tone}">'
                    f'<div class="insight-label">{item["label"]}</div>'
                    f'<div class="insight-value">{item["value"]}</div>'
                    f'<div class="insight-detail">{item["detail"]}</div></div>',
                    unsafe_allow_html=True,
                )
    st.caption(f"Showing {len(filtered):,} hourly forecasts · {start:%b %d} – {end:%b %d, %Y} · "
               f"hours {selected_hours[0]:02d}:00–{selected_hours[1]:02d}:00 PT")

    line, hourly, peaks, comparison = build_figures(filtered)
    st.plotly_chart(line, width="stretch", key="demand_timeline")
    left, right = st.columns(2)
    with left:
        st.plotly_chart(hourly, width="stretch", key="hourly_pattern")
    with right:
        st.plotly_chart(peaks, width="stretch", key="daily_peaks")
    st.plotly_chart(comparison, width="stretch", key="weekday_weekend")
    st.caption("Forecast values are CAISO day-ahead estimates. Area forecasts are not actual demand or settlement data.")


if __name__ == "__main__":
    main()
