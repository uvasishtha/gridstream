# GridStream

GridStream is a local CAISO electricity market data platform for exploring demand forecasts, actual demand, and day-ahead wholesale prices. It turns public CAISO OASIS responses into archived, queryable data and analytics that support operational checks, forecasting experiments, and market analysis.

California's grid operator publishes supply and demand information through OASIS. These data are useful for studying daily and seasonal load patterns, comparing forecasts with realized demand, and understanding how demand and wholesale prices move over time. GridStream keeps forecasts distinct from observed demand and avoids summing overlapping CAISO area series.

![GridStream database-backed analytics dashboard](docs/images/gridstream-dashboard.png)

*Previously captured database-backed Streamlit view using a local database named `gridstream-demo.duckdb`. That database is not tracked; displayed values are illustrative and do not describe the current local database or a fresh clone.*

## Contents

- [What is implemented](#what-is-implemented)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Dashboard preview](#dashboard-preview)
- [Forecasting methodology](#forecasting-methodology)
- [Data coverage and limitations](#data-coverage-and-limitations)
- [Installation](#installation)
- [Run the dashboards](#run-the-dashboards)
- [Ingest and analyze data](#ingest-and-analyze-data)
- [Run Airflow with Docker Compose](#run-airflow-with-docker-compose)
- [Repository layout](#repository-layout)
- [Tests and lint](#tests-and-lint)
- [Future improvements](#future-improvements)

## What is implemented

- **CAISO OASIS ingestion:** Python clients load day-ahead demand forecasts (`SLD_FCST`), actual demand (`SLD_FCST` with the `ACTUAL` market run), and day-ahead locational marginal prices (`PRC_LMP`).
- **Raw response archiving:** downloaded ZIP responses and request metadata are retained alongside parsed observations. Bounded backfills track success by dataset and trade date, skip completed dates on reruns, and can retry failed dates.
- **DuckDB analytical storage:** raw source responses, normalized market observations, ingestion state, quality results, forecasts, metrics, and anomaly results are stored in DuckDB schemas.
- **dbt transformations:** staging and intermediate models feed hourly and daily demand and price marts, demand profiles, forecast accuracy, and price volatility models.
- **Airflow orchestration:** local DAGs cover incremental ingestion, bounded backfills, failed-date recovery, data quality, and dbt transformations. PostgreSQL is used for Airflow's metadata database; DuckDB holds GridStream data.
- **Demand forecasting:** a recursive 24-hour forecast workflow evaluates a weekly seasonal-naive baseline and a Random Forest on a time-ordered holdout of actual demand.
- **Model evaluation and comparison:** MAE, RMSE, WAPE, and bias are computed and persisted with holdout predictions, future forecasts, and run metadata.
- **Interactive dashboards:** a DuckDB-backed Streamlit/Plotly market dashboard displays analytical marts and computed outputs when available. A separate CSV-backed dashboard explores the included CA ISO-TAC demand forecast export.
- **Anomaly analysis:** demand and price observations can be compared with prior observations for the same Pacific local hour-of-week; results and explanations are persisted.

## Architecture

```mermaid
flowchart LR
    O[CAISO OASIS] --> I[Python ingestion clients]
    I --> R[Raw ZIP archive and raw.caiso_responses]
    I --> D[DuckDB analytics tables]
    I --> Q[DuckDB ops ingestion and quality records]
    D --> T[dbt staging and intermediate models]
    T --> M[dbt analytical marts]
    D --> F[Forecast training and evaluation]
    F --> P[Persisted metrics and forecast outputs]
    D --> A[Seasonal anomaly analysis]
    M --> V[Database-backed Streamlit and Plotly dashboard]
    P --> V
    A --> V
    S[Tracked CA ISO-TAC forecast CSV] --> C[CSV-backed Streamlit and Plotly dashboard]
    AF[Airflow DAGs] --> I
    AF --> Q
    AF --> T
    PG[(PostgreSQL Airflow metadata)] -. orchestration state .-> AF
```

The main analytical path is **CAISO OASIS → Python ingestion → raw archives and DuckDB → dbt and analytics → dashboard**. The CSV dashboard is a separate showcase: it reads the tracked `caiso_demand_forecast.csv` file and does not query DuckDB or generate new data.

## Technology stack

| Area | Technologies |
| --- | --- |
| Data ingestion | Python standard library HTTP/ZIP/CSV tools, CAISO OASIS responses |
| Storage | DuckDB for raw, operational, and analytical data; PostgreSQL for Airflow metadata |
| Orchestration | Apache Airflow, Docker Compose |
| Transformation | SQL, dbt Core, dbt-duckdb |
| Modeling | pandas, NumPy, scikit-learn |
| Visualization | Streamlit, Plotly |
| Quality | pytest, Ruff, dbt tests |

## Dashboard preview

The screenshot above is the checked-in database-backed dashboard capture at [`docs/images/gridstream-dashboard.png`](docs/images/gridstream-dashboard.png). It is a real prior application capture, not a current view reproducible from the tracked data assets. The separate CSV-backed forecast dashboard has interactive filters, KPI cards, hourly and daily profiles, and weekday/weekend comparisons; no screenshot of that dashboard is included.

To capture a fresh screenshot, launch the chosen dashboard using the commands below, open it in a browser, and save the capture under `docs/images/`. Only replace the existing image after confirming the new capture shows the intended dashboard and has no fabricated or placeholder data.

## Forecasting methodology

`gridstream forecast` reads **actual hourly demand** for one area. It aggregates source intervals by UTC hour, requires a continuous hourly history, and uses Pacific local calendar features. The current feature set includes cyclic hour-of-day, weekday, and day-of-year values; 24-hour and 168-hour lags; and the mean of the prior 24 observed or recursively predicted hours.

The default evaluation uses the latest seven complete days as a chronological holdout. The model is trained only on history before that window. Both the baseline and model predict the holdout recursively, so predictions from earlier holdout hours feed later lag features. The baseline repeats the value from one week earlier. The Random Forest uses 200 trees, `min_samples_leaf=3`, all features, and `random_state=42`. After evaluation, a model is refit on all available actual-demand history and both approaches produce the next 24 hours. The run metadata, metrics, holdout predictions, and future predictions are written to DuckDB.

Metrics are MAE and RMSE in MW, WAPE in percent, and mean signed error (bias) in MW. The implementation requires at least 14 days of usable training rows after the 168-hour seasonal lag, plus the selected holdout; the default seven-day holdout therefore needs at least 28 days of continuous hourly actual data. Forecast metrics are not reported here because the inspected local database currently has no actual-demand rows and no persisted forecast runs. Previously supplied local holdout values could not be independently verified against this state.

This is a single-area, short-horizon baseline study. The current features do not include weather, prices, holidays, or grid events; it does not produce prediction intervals. Recursive errors can accumulate across the horizon, and the evaluation covers only one latest holdout window per run.

## Data coverage and limitations

The database and raw archives under `data/` are ignored by Git and are not included in a fresh clone. The repository does include one forecast CSV for the CSV dashboard. In the inspected local workspace, the ignored DuckDB database had:

| Dataset | Inspected workspace | Fresh clone / limitations |
| --- | --- | --- |
| Demand forecast | 26,736 rows across 36 areas, with observations from Apr 15, 2025 through Dec 14, 2026. The CA ISO-TAC series contains 744 rows in DuckDB. | Requires ingestion to recreate; does not represent actual demand. |
| CA ISO-TAC forecast CSV | 720 hourly rows from Nov 15 through Dec 14, 2026. | Tracked in the repository and immediately usable by the CSV dashboard. |
| Actual demand | 0 rows in the inspected database. | Ingestion is implemented; real observations are needed for forecast training and matched accuracy analysis. |
| Wholesale prices | 0 rows in the inspected database. | Ingestion is implemented; real observations are needed for price marts and charts. |
| Forecast runs and metrics | 0 persisted runs and 0 metric rows in the inspected database. | Generated by the forecast command after sufficient actual demand has been ingested. |

The extra 24 CA ISO-TAC DuckDB observations compared with the CSV come from a separate Apr 15, 2025 load in the local database. Data under `data/` is local state and is not a reproducible repository asset. CAISO area series overlap; use `CA ISO-TAC` for the system-level view and analyze other areas separately instead of summing them.

## Installation

Use Python 3.12 for the full workflow, especially the pinned dbt integration. The checked-in CI configuration uses Python 3.12; the package itself declares Python 3.11 or newer.

```bash
git clone https://github.com/uvasishtha/gridstream.git
cd gridstream
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e '.[dev,analytics,dashboard]'
```

The CSV dashboard uses the tracked CSV by default. Set `GRIDSTREAM_FORECAST_CSV` to use a different file. The ingestion CLI reads these optional environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `GRIDSTREAM_DATABASE` | `data/gridstream.duckdb` | DuckDB database path |
| `GRIDSTREAM_RAW_DIR` | `data/raw` | Directory for raw CAISO response archives |
| `GRIDSTREAM_LOG_LEVEL` | `INFO` | Python log level |
| `GRIDSTREAM_FORECAST_CSV` | repository `caiso_demand_forecast.csv` | CSV dashboard input path |

No CAISO credentials are required for the public OASIS endpoints. Ingestion commands make live requests; use bounded date ranges and request intervals.

## Run the dashboards

Launch the standalone forecast CSV dashboard:

```bash
streamlit run src/gridstream/forecast_dashboard.py
```

Launch the DuckDB-backed market dashboard after ingesting data and building dbt marts:

```bash
streamlit run src/gridstream/dashboard.py
```

The database-backed dashboard opens with explicit setup or empty states when source data or derived tables are missing. It reads the DuckDB database in read-only mode.

## Ingest and analyze data

The CLI creates the required DuckDB schemas additively when it opens a write connection. A backfill start and end date are inclusive.

```bash
# A bounded demand-forecast backfill
gridstream backfill --start 2026-11-15 --end 2026-12-14 --interval 3

# Retry only failed dates for that dataset and date range
gridstream backfill --start 2026-11-15 --end 2026-12-14 --retry-failed --interval 3

# Ingest all supported datasets for a bounded date range
gridstream backfill --start YYYY-MM-DD --end YYYY-MM-DD \
  --datasets demand_forecast actual_demand wholesale_prices --interval 3

# Validate one dataset for a California trade date
gridstream quality --dataset demand_forecast --date 2026-12-14

# Build source freshness and dbt analytical models
dbt source freshness --project-dir dbt --profiles-dir dbt
dbt build --project-dir dbt --profiles-dir dbt

# Evaluate actual-demand forecasts and refresh anomaly results
gridstream forecast --area 'CA ISO-TAC'
gridstream anomalies --dataset all
```

Other CLI commands include `gridstream actual --date YYYY-MM-DD`, `gridstream lmp --date YYYY-MM-DD`, and `gridstream incremental --lookback-days 3`. Run `gridstream --help` or `gridstream <command> --help` for options. Forecasting needs enough continuous actual-demand history; the included CSV contains forecasts and cannot be used as actuals.

## Run Airflow with Docker Compose

Docker Compose runs Airflow, PostgreSQL, and the GridStream CLI. Copy `.env.example` to `.env` and set non-empty values for `AIRFLOW_DB_PASSWORD`, `AIRFLOW_SECRET_KEY`, `AIRFLOW_ADMIN_USERNAME`, and `AIRFLOW_ADMIN_PASSWORD`. For example, generate hex values with `openssl rand -hex 24` for the database password and secret key, and set a local admin username and password. Keep `.env` private; it is ignored by Git.

Build the dbt image used by the Airflow dbt DAG, then start the services:

```bash
cp .env.example .env
# Edit .env and set the required credentials before starting services.
docker compose --profile dbt build dbt-runner
docker compose up --build airflow-init airflow-scheduler airflow-webserver
```

Open Airflow at `http://localhost:8080` and sign in with the configured admin credentials. The compose file mounts a named volume for DuckDB and raw files. Stop the services with `docker compose down`; add `-v` only if you intend to remove the persisted Compose volumes and their data.

## Repository layout

```text
src/gridstream/      ingestion, storage, quality, forecasting, analytics, dashboards, CLI
dbt/models/          staging, intermediate, and mart SQL models
dbt/tests/           custom SQL data test
airflow/dags/        daily, backfill, recovery, quality, and dbt workflows
tests/               Python unit and integration tests
docs/images/         checked-in dashboard screenshot
caiso_demand_forecast.csv  tracked CSV dashboard input
```

## Tests and lint

The suite includes ingestion, pipeline, forecast, anomaly, dbt, Airflow, and dashboard checks. The dbt integration test is skipped on Python 3.14 and runs on Python 3.12 in CI.

```bash
pytest
ruff check src tests airflow/dags
dbt parse --project-dir dbt --profiles-dir dbt --no-partial-parse
```

The dbt project currently contains 17 models and 28 generated schema and SQL tests.

## Future improvements

- Populate actual-demand and day-ahead price history so the actual-vs-forecast and price analyses can be evaluated on real observations.
- Add a repeatable evaluation report across multiple holdout windows, seasons, areas, and forecast horizons.
- Test weather, holiday, and grid-event features, and evaluate prediction intervals.
- Add price and demand views to the CSV dashboard or use the database-backed dashboard once its marts are populated.
- Add freshness monitoring and reviewed alerts for failed ingestion or anomalous observations.
