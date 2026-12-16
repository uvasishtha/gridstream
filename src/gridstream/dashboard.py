"""Interactive, local Streamlit dashboard for CAISO demand and prices."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

from gridstream.dashboard_data import (
    actual_demand,
    anomalies,
    available_relations,
    demand_areas,
    forecast_accuracy,
    forecast_run_ids,
    forecast_run_metrics,
    forecast_values,
    hourly_prices,
    market_dates,
    price_nodes,
    price_volatility,
)
from gridstream.settings import Settings

PACIFIC = "America/Los_Angeles"
REQUIRED_RELATIONS = {
    "dbt.mart_hourly_actual_demand",
    "dbt.mart_forecast_accuracy",
    "dbt.mart_hourly_prices",
}


def _localize(frame, column: str = "interval_start"):
    result = frame.copy()
    result["time_pacific"] = result[column].dt.tz_convert(PACIFIC)
    return result


def _show_setup(database_path: Path, missing_relations: set[str]) -> None:
    st.warning("The analytical tables are not ready yet. GridStream does not generate sample market data.")
    if not database_path.exists():
        st.code(
            "gridstream backfill --start YYYY-MM-DD --end YYYY-MM-DD "
            "--datasets demand_forecast actual_demand wholesale_prices --interval 3"
        )
    st.markdown("Build the dbt marts and computed outputs from the real ingested CAISO history:")
    st.code(
        "dbt source freshness --project-dir dbt --profiles-dir dbt\n"
        "dbt build --project-dir dbt --profiles-dir dbt\n"
        "gridstream forecast --area 'CA ISO-TAC'\n"
        "gridstream anomalies --dataset all"
    )
    if missing_relations:
        st.caption("Waiting for: " + ", ".join(sorted(missing_relations)))


def _plot_demand(frame, anomalies_frame, title: str):
    localized = _localize(frame)
    figure = px.line(localized, x="time_pacific", y="demand_mw", title=title,
                     labels={"time_pacific": "Interval start (Pacific)", "demand_mw": "Demand (MW)"})
    if not anomalies_frame.empty:
        marked = _localize(anomalies_frame)
        figure.add_scatter(
            x=marked["time_pacific"], y=marked["observed_value"], mode="markers",
            name="Demand anomaly", marker={"color": "#d62728", "size": 10, "symbol": "x"},
            customdata=marked[["seasonal_median", "robust_z", "explanation"]],
            hovertemplate=("%{x}<br>Observed: %{y:.0f} MW<br>Seasonal median: %{customdata[0]:.0f} MW"
                           "<br>Robust z: %{customdata[1]:.2f}<br>%{customdata[2]}<extra></extra>"),
        )
    figure.update_layout(hovermode="x unified")
    return figure


def _render_overview(database_path: Path, area: str, node: str, start: date, end: date) -> None:
    demand = actual_demand(database_path, area, start, end)
    prices = hourly_prices(database_path, node, start, end)
    demand_flags = anomalies(database_path, "actual_demand", start, end, area)
    price_flags = anomalies(database_path, "wholesale_prices", start, end, f"{node}|LMP")
    latest_demand = float(demand["demand_mw"].iloc[-1]) if not demand.empty else None
    mean_price = float(prices["price_per_mwh"].mean()) if not prices.empty else None
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Latest observed demand", f"{latest_demand:,.0f} MW" if latest_demand is not None else "—")
    col2.metric("Selected-period average price", f"${mean_price:,.2f}/MWh" if mean_price is not None else "—")
    col3.metric("Demand anomalies", f"{len(demand_flags):,}")
    col4.metric("Price anomalies", f"{len(price_flags):,}")
    if demand.empty:
        st.info("No actual demand observations exist for these filters.")
    else:
        st.plotly_chart(_plot_demand(demand, demand_flags, f"Actual CAISO demand · {area}"),
                        width="stretch")
    if prices.empty:
        st.info("No day-ahead price observations exist for these filters.")
    else:
        localized = _localize(prices)
        figure = px.line(localized, x="time_pacific", y="price_per_mwh",
                         labels={"time_pacific": "Interval start (Pacific)",
                                 "price_per_mwh": "Day-ahead LMP ($/MWh)"},
                         title=f"Day-ahead price · {node}")
        if not price_flags.empty:
            marked = _localize(price_flags)
            figure.add_scatter(
                x=marked["time_pacific"], y=marked["observed_value"], mode="markers",
                name="Price anomaly", marker={"color": "#d62728", "size": 10, "symbol": "x"},
                customdata=marked[["seasonal_median", "robust_z", "explanation"]],
                hovertemplate=("%{x}<br>Observed: $%{y:.2f}/MWh<br>Seasonal median: "
                               "$%{customdata[0]:.2f}/MWh<br>Robust z: %{customdata[1]:.2f}"
                               "<br>%{customdata[2]}<extra></extra>"),
            )
        figure.update_layout(hovermode="x unified")
        st.plotly_chart(figure, width="stretch")
    st.caption("Demand is CAISO's OASIS ACTUAL series; prices are the selected node's day-ahead LMP. "
               "Timestamps are displayed in America/Los_Angeles."
               " Negative electricity prices are valid and retained.")


def _render_demand(database_path: Path, area: str, start: date, end: date) -> None:
    demand = actual_demand(database_path, area, start, end)
    flags = anomalies(database_path, "actual_demand", start, end, area)
    if demand.empty:
        st.info("No actual demand observations exist for these filters.")
        return
    st.plotly_chart(_plot_demand(demand, flags, f"Hourly actual demand · {area}"),
                    width="stretch")
    accuracy = forecast_accuracy(database_path, area, start, end)
    st.subheader("CAISO day-ahead forecast accuracy")
    if accuracy.empty:
        st.info("No matched forecast and actual intervals are available for this period.")
    else:
        chart = px.line(accuracy, x="trade_date", y=["mae_mw", "rmse_mw"], markers=True,
                        labels={"trade_date": "California trade date", "value": "Error (MW)",
                                "variable": "Metric"})
        st.plotly_chart(chart, width="stretch")
        st.dataframe(accuracy, width="stretch", hide_index=True)
    st.subheader("Forecast model evaluation")
    runs = forecast_run_ids(database_path)
    if runs.empty:
        st.info("No model forecast run has been recorded. Run `gridstream forecast` after ingesting "
                "at least several weeks of complete hourly actual demand.")
    else:
        run = runs.loc[runs["area"] == area].head(1)
        if run.empty:
            st.info(f"No model run is available for {area}.")
        else:
            run_id = run.iloc[0]["run_id"]
            st.caption(f"Run {run_id} · evaluation {run.iloc[0]['evaluation_start']} to "
                       f"{run.iloc[0]['evaluation_end']}; forecasts use actuals only up to each cutoff.")
            metrics = forecast_run_metrics(database_path, run_id)
            if metrics.empty:
                st.info("The latest model run has no persisted evaluation metrics.")
            else:
                st.dataframe(metrics, width="stretch", hide_index=True)
            evaluation = forecast_values(database_path, run_id, "evaluation")
            if not evaluation.empty:
                pivot = evaluation.pivot(index="interval_start", columns="model_name", values="forecast_mw")
                actual = evaluation.drop_duplicates("interval_start").set_index("interval_start")["actual_mw"]
                pivot["actual_mw"] = actual
                chart_data = pivot.reset_index().melt("interval_start", var_name="series", value_name="demand_mw")
                chart_data["time_pacific"] = chart_data["interval_start"].dt.tz_convert(PACIFIC)
                figure = px.line(chart_data, x="time_pacific", y="demand_mw", color="series",
                                 title="Recursive 7-day holdout: observed vs. forecast",
                                 labels={"time_pacific": "Interval start (Pacific)", "demand_mw": "Demand (MW)"})
                st.plotly_chart(figure, width="stretch")
            future = forecast_values(database_path, run_id, "future")
            if not future.empty:
                st.subheader("Next-hour forecasts from the latest model run")
                future["time_pacific"] = future["interval_start"].dt.tz_convert(PACIFIC)
                chart = px.line(future, x="time_pacific", y="forecast_mw", color="model_name",
                                labels={"time_pacific": "Interval start (Pacific)", "forecast_mw": "Demand (MW)",
                                        "model_name": "Model"})
                st.plotly_chart(chart, width="stretch")


def _render_prices(database_path: Path, node: str, start: date, end: date) -> None:
    prices = hourly_prices(database_path, node, start, end)
    flags = anomalies(database_path, "wholesale_prices", start, end, f"{node}|LMP")
    if prices.empty:
        st.info("No day-ahead price observations exist for these filters.")
    else:
        localized = _localize(prices)
        figure = px.line(localized, x="time_pacific", y="price_per_mwh",
                         labels={"time_pacific": "Interval start (Pacific)",
                                 "price_per_mwh": "LMP ($/MWh)"}, title=f"Hourly LMP · {node}")
        if not flags.empty:
            marked = _localize(flags)
            figure.add_scatter(x=marked["time_pacific"], y=marked["observed_value"], mode="markers",
                               name="Detected outlier", marker={"color": "#d62728", "size": 10, "symbol": "x"})
        st.plotly_chart(figure, width="stretch")
        volatility = price_volatility(database_path, node, start, end)
        st.subheader("Daily price distribution")
        if volatility.empty:
            st.info("No daily price-volatility results exist for these filters.")
        else:
            st.dataframe(volatility, width="stretch", hide_index=True)
            chart = px.line(volatility, x="trade_date", y="price_volatility_stddev_per_mwh", markers=True,
                            labels={"trade_date": "California trade date",
                                    "price_volatility_stddev_per_mwh": "Price standard deviation ($/MWh)"},
                            title="Day-ahead LMP volatility by trade date")
            st.plotly_chart(chart, width="stretch")
    st.subheader("Seasonal price anomalies")
    st.caption("Each interval is compared only with the prior 56 days at the same Pacific weekday/hour. "
               "Flags require at least four prior seasonal observations and a robust deviation of 3.5 or more.")
    if flags.empty:
        st.info("No stored price anomalies match these filters. Run `gridstream anomalies --dataset all` "
                "to refresh them after new ingestion.")
    else:
        st.dataframe(flags, width="stretch", hide_index=True)


def _render_data_status(database_path: Path, relations: set[str], first: date, last: date) -> None:
    st.subheader("Source coverage")
    st.write(f"Actual demand coverage: **{first} to {last}** (California trade dates).")
    if last < date.today() - timedelta(days=5):
        st.warning("The latest actual demand is more than five days old. Run incremental ingestion before "
                   "treating dashboard outputs as current.")
    st.write("dbt tables available:")
    st.code("\n".join(sorted(name for name in relations if name.startswith("dbt."))) or "No dbt tables")
    st.write(f"DuckDB file: `{database_path}`")
    st.caption("CAISO OASIS history and publication timing are limited; results describe ingested source "
               "records and are not settlement statements or operational forecasts.")


def main() -> None:
    st.set_page_config(page_title="GridStream | CAISO Market Analytics", page_icon="⚡", layout="wide")
    st.title("GridStream")
    st.markdown("**California electricity demand, forecast performance, and wholesale market prices**")
    default_path = str(Settings().database_path)
    database_path = Path(st.sidebar.text_input("DuckDB database", value=default_path)).expanduser()
    try:
        relations = available_relations(database_path)
    except (FileNotFoundError, OSError, duckdb.Error) as error:
        st.error(f"Unable to open the configured DuckDB database: {error}")
        _show_setup(database_path, REQUIRED_RELATIONS)
        return
    missing = REQUIRED_RELATIONS - relations
    if missing:
        _show_setup(database_path, missing)
        return
    areas = demand_areas(database_path)
    nodes = price_nodes(database_path)
    if not areas or not nodes:
        _show_setup(database_path, REQUIRED_RELATIONS)
        return
    first, last = market_dates(database_path)
    sidebar_area = "CA ISO-TAC" if "CA ISO-TAC" in areas else areas[0]
    area = st.sidebar.selectbox("Demand area", areas, index=areas.index(sidebar_area))
    node = st.sidebar.selectbox("Day-ahead price node", nodes)
    date_filter = st.sidebar.date_input("California trade dates", value=(max(first, last - timedelta(days=29)), last),
                                        min_value=first, max_value=last)
    if not isinstance(date_filter, tuple) or len(date_filter) != 2:
        st.info("Select a start and end trade date to filter the dashboard.")
        return
    start, end = date_filter
    if start > end:
        st.error("The start date must be on or before the end date.")
        return

    overview_tab, demand_tab, prices_tab, status_tab = st.tabs(
        ["Market overview", "Demand & forecast", "Prices & anomalies", "Data status"]
    )
    with overview_tab:
        _render_overview(database_path, area, node, start, end)
    with demand_tab:
        _render_demand(database_path, area, start, end)
    with prices_tab:
        _render_prices(database_path, node, start, end)
    with status_tab:
        _render_data_status(database_path, relations, first, last)


if __name__ == "__main__":
    main()
