# GridStream

GridStream is a local-first CAISO electricity data platform. It collects day-ahead demand forecasts and market data, records source responses and ingestion status, and turns normalized data into quality checks, SQL analytics, and interactive dashboards. It provides a repeatable way to inspect CAISO demand history without treating a forecast as observed demand or adding overlapping regional series together.

![GridStream database-backed dashboard with CAISO demand and day-ahead prices](docs/images/gridstream-dashboard.png)

*The database-backed Streamlit dashboard reads GridStream analytics tables. The separate forecast dashboard reads the CSV export described below.*

## What it does

- **Ingests CAISO OASIS data:** day-ahead demand forecasts (`SLD_FCST`), actual demand (`SLD_FCST` with the `ACTUAL` market run), and day-ahead locational marginal prices (`PRC_LMP`).
- **Runs bounded backfills and incremental recovery:** each California trade date is tracked independently, successful dates are skipped on normal reruns, and failed dates can be retried. Transient HTTP errors use bounded retries and honor CAISO `Retry-After` headers.
- **Keeps raw and normalized data:** response ZIPs are archived, their bytes and metadata are recorded in DuckDB, and parsed observations are upserted into analytics tables.
- **Checks data quality:** validates intervals, values, completeness, freshness, and ingestion metadata, then records results in `ops.quality_results`.
- **Builds SQL analytics:** dbt models create hourly and daily demand and price marts, regional profiles, and matched forecast accuracy when both forecast and actual data are present.
- **Supports forecasting and anomaly analysis:** a seasonal-naive benchmark and random-forest model are evaluated on held-out actual demand; seasonal robust checks record demand and price anomalies.
- **Provides two Streamlit/Plotly dashboards:** one reads database-backed marts and computed outputs; the other visualizes the current CA ISO-TAC forecast CSV without connecting to DuckDB.

## Dashboard preview and capabilities

The database-backed dashboard shows actual demand, forecast accuracy, day-ahead prices, persisted model forecasts, source coverage, and anomaly flags when the corresponding tables have data. The **CSV-backed forecast dashboard** uses `caiso_demand_forecast.csv` and provides:

- KPI cards for average, peak, minimum, and observation count.
- An interactive hourly demand trend with timestamp and MW hover details.
- Average demand by Pacific local hour, with the peak hour highlighted.
- Daily peak demand and weekday-versus-weekend averages.
- Automatically calculated insights for the highest-demand day, peak average hour, and weekday/weekend difference.
- Date-range and hour-range filters that update all KPIs, insights, and charts.

The current CSV contains **720 CA ISO-TAC hourly forecast observations** for **November 15–December 14, 2026**. It is an export of the CA ISO-TAC area from the broader **25,920-row backfill across 36 CAISO areas**. The dashboard treats values as forecasts, not actual demand.

## Architecture

```mermaid
flowchart LR
    O[CAISO OASIS API] --> I[Python ingestion clients]
    I --> R[Raw ZIP archive and raw.caiso_responses]
    I --> D[DuckDB analytics tables]
    I --> Q[DuckDB ops metadata and quality results]
    D --> T[dbt SQL models and marts]
    D --> M[Forecast and anomaly outputs]
    T --> B[Database-backed Streamlit dashboard]
    M --> B
    X[caiso_demand_forecast.csv] --> C[CSV-backed Streamlit / Plotly dashboard]
    A[Airflow] --> I
    A --> Q
    A --> T
    P[PostgreSQL] -. Airflow metadata only .-> A
```

The database-backed path is **CAISO → Python ingestion → raw archives and DuckDB → dbt/analytics → database dashboard**. DuckDB stores CAISO raw responses, normalized observations, operational metadata, and analytical outputs. Airflow can schedule and retry pipeline tasks; its own orchestration metadata is stored separately in PostgreSQL.

The forecast showcase dashboard is a separate path: **CSV export → pandas → Streamlit and Plotly**. It reads the local CSV directly and does not query or modify DuckDB. The dashboard expects `caiso_demand_forecast.csv` in the project root; provide that input file when setting up a fresh clone, or set `GRIDSTREAM_FORECAST_CSV` to its location. The dashboard does not generate the export.

## Data available in the current sample

| Dataset | Current sample | Notes |
| --- | --- | --- |
| CA ISO-TAC forecast CSV | 720 hourly rows, Nov 15–Dec 14, 2026 | Powers the CSV-backed dashboard. |
| All-area forecast backfill | 25,920 rows, 36 areas, same 30 dates | Stored in `analytics.demand_forecast` in the local DuckDB database. |
| Actual demand and wholesale prices | Ingestion clients and tables are implemented | These tables are empty in the current local database; related analysis requires ingesting those datasets. |

CAISO area series include overlapping aggregates. Use `CA ISO-TAC` for the system-level forecast view; compare other areas separately rather than summing all areas.

## Technology

- **Python** for ingestion clients, orchestration, validation, forecasting, and dashboard code.
- **DuckDB** for the local analytical database and **SQL/dbt** for transformations and marts.
- **Streamlit, pandas, and Plotly** for interactive local dashboards and charts.
- **scikit-learn** for the random-forest forecast model.
- **Apache Airflow, Docker Compose, and PostgreSQL** for optional scheduled orchestration; PostgreSQL stores Airflow metadata, not CAISO analytics.
- **pytest and Ruff** for tests and lint checks.

## Setup

Python 3.12 is the tested environment for the complete workflow. The core package supports Python 3.11 or newer.

```bash
git clone https://github.com/uvasishtha/gridstream.git
cd gridstream
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e '.[dev,analytics,dashboard]'
```

Set the local database and raw archive paths if you want to override their defaults (`data/gridstream.duckdb` and `data/raw`):

```bash
export GRIDSTREAM_DATABASE=data/gridstream.duckdb
export GRIDSTREAM_RAW_DIR=data/raw
export GRIDSTREAM_LOG_LEVEL=INFO
```

The CSV forecast dashboard only needs the `dashboard` extra and the CSV file. The database is not required to run it.

## Run the dashboards

Start the **CSV-backed CA ISO-TAC forecast dashboard**:

```bash
streamlit run src/gridstream/forecast_dashboard.py
```

Start the **database-backed market analytics dashboard** after loading data and building the dbt marts:

```bash
streamlit run src/gridstream/dashboard.py
```

The database-backed dashboard reads from DuckDB in read-only mode and displays explicit empty states when marts or source observations are unavailable.

## Run ingestion and analytics

The CLI creates missing GridStream database schemas and tables additively when it opens a write connection. The backfill range is inclusive and makes live CAISO requests; pace requests and keep the date range bounded.

```bash
# One bounded forecast-only backfill
gridstream backfill --start 2026-11-15 --end 2026-12-14 --interval 3

# Retry only failed dates in that same range
gridstream backfill --start 2026-11-15 --end 2026-12-14 --retry-failed --interval 3

# Backfill multiple datasets
gridstream backfill --start YYYY-MM-DD --end YYYY-MM-DD \
  --datasets demand_forecast actual_demand wholesale_prices --interval 3

# Validate one dataset/date
gridstream quality --dataset demand_forecast --date 2026-12-14

# Build SQL marts after source data is available
dbt build --project-dir dbt --profiles-dir dbt

# Run model evaluation and anomaly analysis after actual demand/prices are loaded
gridstream forecast --area 'CA ISO-TAC'
gridstream anomalies --dataset all
```

The `actual` and `lmp` CLI commands ingest a single trade date. `GRIDSTREAM_DATABASE`, `GRIDSTREAM_RAW_DIR`, and `GRIDSTREAM_LOG_LEVEL` configure the CLI. No CAISO credentials are required for public OASIS data.

## Repository layout

```text
src/gridstream/       ingestion, DuckDB schema, backfill, quality, analytics, dashboards, CLI
dbt/models/           staging, intermediate, and mart SQL
airflow/dags/         daily, backfill, recovery, quality, and dbt workflows
tests/                ingestion, backfill, analytics, and dashboard tests
docs/images/          dashboard screenshots
caiso_demand_forecast.csv  local CSV input for the forecast dashboard
```

## Next steps

- Populate actual demand and wholesale LMP tables for the selected period.
- Compare day-ahead forecasts against matched actual intervals by area, hour, and date.
- Add price and demand views to the current CSV dashboard or refresh the database-backed dashboard with the populated marts.

## Tests and lint

```bash
pytest
ruff check src tests airflow/dags
dbt parse --project-dir dbt --profiles-dir dbt --no-partial-parse
```
