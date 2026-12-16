# GridStream

GridStream ingests CAISO OASIS data into DuckDB and turns it into tested analytical marts, evaluated demand forecasts, explainable price and demand anomaly flags, and an interactive local dashboard. It preserves bounded, recoverable ingestion workflows, raw archival, dbt transformations, and optional Airflow orchestration.

![GridStream dashboard showing real CAISO demand, day-ahead prices, and detected demand anomalies](docs/images/gridstream-dashboard.png)

*Live CAISO sample, CA ISO-TAC demand and SP15 day-ahead LMP, November 11–December 10, 2026. The dashboard is interactive when run locally.*

### Technology stack

- **Python and DuckDB** for ingestion, raw response archival, data quality, model outputs, and local analytical storage.
- **dbt Core with dbt-duckdb** for tested, lineage-aware demand, forecast-accuracy, and price marts.
- **scikit-learn** for the evaluated recursive demand model; seasonal robust statistics for interpretable anomaly flags.
- **Streamlit and Plotly** for local interactive exploration of demand, forecasts, price volatility, and anomalies.
- **Apache Airflow, Docker Compose, and PostgreSQL** for optional local orchestration and Airflow metadata; Airflow and dbt run in separate containers to preserve dependency constraints.

## Data sources and semantics

- **Day-ahead demand forecast:** `SLD_FCST`, market run `DAM`.
- **Actual demand:** the same official `SLD_FCST` report with `market_run_id=ACTUAL`. CAISO says OASIS market output can differ from telemetry-based Today's Outlook.
- **Day-ahead LMP:** `PRC_LMP`, `market_run_id=DAM`, selected node `TH_SP15_GEN-APND` by default; supply `--node` to query a different node. LMP is stored in $/MWh. Negative prices are retained.

The CAISO OASIS FAQ documents the `SLD_FCST` request, `ACTUAL` market/process, timestamps, and report version. The OASIS API specification documents the `PRC_LMP` report and the `node` selection parameter. Consult the official [OASIS FAQ](https://www.caiso.com/documents/oasis-frequently-asked-questions.pdf), [OASIS API specification](https://www.caiso.com/documents/oasisapispecification.pdf), [OASIS portal](https://www.caiso.com/systems-applications/portals-applications/open-access-same-time-information-system-oasis), and [CAISO terms](https://www.caiso.com/privacy-terms-of-use). Requests are per California trade date, include bounded retries, and are paced during backfills. CAISO does not publish a numeric public API quota in the linked terms; avoid excessive requests.

OASIS retains limited history in the live interface; the FAQ describes 39 months for most reports. Older history may require CAISO's separate historical downloader. Actual demand can be revised and CAISO has previously published discrepancy notices. Forecast and actual are therefore kept in distinct tables and source archives.

## Architecture

```mermaid
flowchart LR
    O[CAISO OASIS SingleZip] --> F[Forecast client]
    O --> A[Actual demand client]
    O --> L[Day-ahead LMP client]
    F --> R[Raw ZIP archive and raw.caiso_responses]
    A --> R
    L --> R
    F --> D[analytics.demand_forecast]
    A --> AD[analytics.actual_demand]
    L --> P[analytics.wholesale_prices]
    D --> Q[Persisted quality checks and ingestion metadata]
    AD --> Q
    P --> Q
    D --> DBT[dbt staging, intermediate, marts]
    AD --> DBT
    P --> DBT
    AIR[Airflow DAGs] --> F
    AIR --> A
    AIR --> L
    AIR --> Q
    DBT --> MART[Demand, forecast error, price, peak/off-peak analyses]
    AD --> MODEL[Leakage-safe demand evaluation and forecasts]
    AD --> ANOM[Seasonal demand and price anomalies]
    P --> ANOM
    MODEL --> OUT[Forecast runs, metrics, anomaly flags in DuckDB]
    ANOM --> OUT
    MART --> DASH[Streamlit local dashboard]
    OUT --> DASH
```

DuckDB is the analytical store. `raw.caiso_responses` holds the exact source bytes and request metadata. `analytics` contains idempotent normalized data. `ops` records date-level status, pipeline runs, failed dates, and quality results. Each normalized relation has a primary key and ingestion uses transactional upserts. California trade dates are converted from Pacific midnight to UTC; the elapsed hours in a trade day are 23, 24, or 25 across daylight-saving transitions.

The source contains overlapping geographic aggregates. The daily system-demand mart uses only `CA ISO-TAC`; the regional mart keeps each named CAISO area separate and never adds them together. The peak/off-peak model's weekday 16:00–20:59 Pacific bucket is an explicitly analytical bucket, not a claim that it is CAISO's settlement definition.

## Repository structure

```text
src/gridstream/       clients, DuckDB schema, pipeline, quality checks, CLI
tests/                mocked response, timezone, recovery, quality, and DAG tests
airflow/dags/          daily, backfill, recovery, quality, and dbt DAGs
dbt/models/            staging, intermediate, and analytical models
Dockerfile.airflow     Python 3.12 Airflow image with GridStream
Dockerfile.dbt         Isolated dbt image for transformations
docker-compose.yml     Airflow, Postgres metadata database, persistent data volume
```

## Local setup

Use Python 3.12 for the complete local workflow, including dbt. Airflow runs in its pinned Python 3.12 container. Python 3.11 or newer can run the core ingestion package, but Python 3.12 is the tested setup for the full portfolio workflow.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev,analytics,dashboard]'
pytest
ruff check src tests airflow/dags
```

Use Python 3.12 for the complete portfolio workflow. The `analytics` extra installs dbt and scikit-learn; `dashboard` installs Streamlit and Plotly. Airflow remains isolated in its Docker image so its pinned dependencies are unaffected.

The CLI reads `GRIDSTREAM_DATABASE`, `GRIDSTREAM_RAW_DIR`, and `GRIDSTREAM_LOG_LEVEL`. Defaults are `data/gridstream.duckdb`, `data/raw`, and `INFO`. No CAISO credentials are required.

## Ingestion commands

The legacy Phase 1 forecast command remains available:

```bash
gridstream --date 2025-04-15
```

Backfills are inclusive and require a finite date range. The default is one second between forecast trade-date requests; use a longer interval for large ranges. A failed day is recorded, and later days continue:

```bash
gridstream backfill --start 2025-04-01 --end 2025-04-03 --interval 3
gridstream backfill --start 2025-04-01 --end 2025-04-03 --retry-failed --interval 3
gridstream backfill --start 2025-04-01 --end 2025-04-03 --force --interval 3
gridstream backfill --start 2025-04-01 --end 2025-04-03 --datasets demand_forecast actual_demand wholesale_prices --interval 3
```

Incremental mode checks a short trailing window and fetches only dates without successful metadata:

```bash
gridstream incremental --end 2025-04-17 --lookback-days 3 --interval 2 --datasets demand_forecast actual_demand wholesale_prices
```

The additional clients accept a single trade date per command. They share the same raw store and normalized database:

```bash
gridstream actual --date 2025-04-15
gridstream lmp --date 2025-04-15
gridstream lmp --date 2025-04-15 --node TH_NP15_GEN-APND
gridstream quality --dataset wholesale_prices --date 2025-04-15
```

## Docker and Airflow

Docker Compose runs Airflow 2.10.5 on Python 3.12, PostgreSQL for Airflow metadata, and a persistent GridStream data volume. The dbt task runs in its own Python 3.12 container so dbt dependencies stay isolated from Airflow's pinned dependencies. The scheduler uses the local Docker socket to start that container and mounts the shared GridStream data volume into it. Airflow's global parallelism is set to one so tasks from separate DAGs do not write DuckDB concurrently. The Docker images support Apple Silicon through multi-platform base images.

Set local secrets before starting (choose URL-safe values for the database password):

```bash
cp .env.example .env
# Edit .env and set AIRFLOW_DB_PASSWORD, AIRFLOW_SECRET_KEY,
# AIRFLOW_ADMIN_USERNAME, and AIRFLOW_ADMIN_PASSWORD.
docker compose --profile dbt build
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Open `http://localhost:8080`. Set schedule overrides in `.env` with `GRIDSTREAM_DAILY_SCHEDULE`, `GRIDSTREAM_RECOVERY_SCHEDULE`, `GRIDSTREAM_QUALITY_SCHEDULE`, and `GRIDSTREAM_DBT_SCHEDULE`; cron expressions use America/Los_Angeles time. The historical backfill DAG is manual and has start/end parameters. Its range must remain bounded. Stop services with `docker compose down`; persistent named volumes are retained. `docker compose down -v` deletes those volumes.

DAGs include daily ingestion and quality tasks, manual bounded forecast backfill, failed forecast-date recovery, standalone quality validation, and dbt source-freshness/build. The dbt-runner Compose service is build-only; Airflow launches it for each scheduled dbt task. Airflow retries and task/DAG timeouts are configured in the DAG files. The daily schedule assumes prior-day reports are published by 09:30 Pacific; tune it to observed CAISO publication latency.

## dbt

The local profile points to `GRIDSTREAM_DATABASE` (defaults to `data/gridstream.duckdb`). Models live under `dbt/models/` and references define lineage:

```bash
dbt source freshness --project-dir dbt --profiles-dir dbt
dbt build --project-dir dbt --profiles-dir dbt
dbt docs generate --project-dir dbt --profiles-dir dbt
```

Models provide hourly and daily forecast and actual demand, local hour-of-week demand profiles, matched forecast accuracy (MAE, RMSE, bias, and WAPE) by trade date and area, and hourly/daily day-ahead price volatility by node. `mart_daily_demand` filters to `CA ISO-TAC` to avoid overlapping geographic double counting. Forecast errors are emitted only where forecast and actual interval/area keys match. WAPE is undefined (NULL) when the absolute actual-demand denominator is zero; MAE and RMSE remain available. Price volatility includes population standard deviation and the largest adjacent hourly price change; the $100/MWh change count is descriptive, not a market alarm threshold.

## Forecasts, anomalies, and dashboard

The forecast command uses hourly CAISO `ACTUAL` demand for the selected area (default `CA ISO-TAC`). It requires at least 168 hours for the weekly seasonal lag, enough complete history to train, and a complete evaluation window. It evaluates a recursive seven-day holdout by default, then emits the next 24 hours from models retrained on all available actuals:

```bash
gridstream forecast --area 'CA ISO-TAC' --evaluation-days 7 --forecast-hours 24
```

The benchmark is a seasonal-naive forecast using demand from 168 hours earlier. The comparison model is a fixed-seed scikit-learn random forest using Pacific hour, weekday, annual cycle, 24-hour and 168-hour lags, and a trailing 24-hour mean. Both validation forecasts advance recursively: each predicted hour, never the corresponding held-out actual, becomes input to the next forecast. Evaluation records MAE, RMSE, WAPE, and signed bias in MW in `analytics.forecast_metrics`; every evaluation and future prediction, run, feature list, model parameters, and library version are stored in DuckDB. Judge the tree model against the observed holdout results; GridStream does not promise that it will beat the baseline.

On a live 36-day CAISO sample (2026-11-05 through 2026-12-10), the final seven-day holdout (2026-12-04 through 2026-12-10) produced:

| Model | MAE (MW) | RMSE (MW) | WAPE | Bias (MW) |
| --- | ---: | ---: | ---: | ---: |
| Seasonal naive (168-hour lag) | 1,368.6 | 1,671.1 | 5.25% | -1,095.4 |
| Random forest | 1,294.5 | 1,726.2 | 4.96% | +770.0 |

The random forest lowered MAE and WAPE on this holdout, but had worse RMSE and changed from under-forecasting to over-forecasting. This is a mixed result from one short period, not evidence that the tree model is generally superior. Re-run the evaluation after each backfill and compare the persisted metrics.

Anomaly checks compare each hourly demand or LMP observation with earlier observations for the same entity and Pacific weekday/hour over a rolling 56-day lookback:

```bash
gridstream anomalies --dataset all
gridstream anomalies --dataset wholesale_prices --lookback-days 56 --minimum-history 4
```

A flag requires at least four prior seasonal observations and a robust deviation of at least 3.5 scaled median absolute deviations. A dispersion floor (at least $50/MWh for prices or 50 MW for demand, adjusted to 25% of the price median or 5% of the demand median) prevents zero historical dispersion from creating infinite scores. Each row in `analytics.market_anomalies` records its observed value, seasonal median, robust score, direction, and explanation. Re-running replaces the selected dataset's flag set so revised source data can clear old flags. These are statistical review cues, not forecasts or proof of market misconduct.

In the live 2026-11-05 through 2026-12-10 sample, the detector flagged 28 CA ISO-TAC demand intervals and no LMP intervals for the selected SP15 node. The empty price result is preserved as a real observation, not replaced with synthetic demonstration flags; isolated fixtures test that historical price spikes are detected and explained.

Launch the local dashboard after installing the extras and building the marts:

```bash
streamlit run src/gridstream/dashboard.py
```

The dashboard reads the DuckDB file selected in its sidebar (default `GRIDSTREAM_DATABASE`), and has Pacific trade-date, area, and node filters. It displays actual demand, matched CAISO forecast accuracy, model holdout and future forecasts, day-ahead prices, daily price distribution, anomaly markers and explanations, source coverage, and explicit empty states when data or model runs are unavailable. It reads real ingested CAISO rows only; tests use isolated fixtures and the dashboard never fabricates demo observations.

### Run with previously ingested local data

No CAISO requests are made in this workflow. Point every command at an existing GridStream DuckDB database containing ingested demand and price history; the raw archive is not needed to query or rebuild analytics:

```bash
export GRIDSTREAM_DATABASE=/path/to/gridstream.duckdb
dbt source freshness --project-dir dbt --profiles-dir dbt
dbt build --project-dir dbt --profiles-dir dbt
gridstream forecast --area 'CA ISO-TAC'
gridstream anomalies --dataset all
streamlit run src/gridstream/dashboard.py
```

If the database is already at the default `data/gridstream.duckdb`, no environment variable is required. Keep `GRIDSTREAM_DATABASE` set to the same file for GridStream, dbt, and the dashboard.

### Ingest live CAISO data, then build the demo

This workflow makes live requests to CAISO OASIS. In a fresh clone, the database and raw archives start empty and are intentionally not included in Git. Choose a bounded multi-week window (forecasting requires several complete weeks of hourly actual demand), then build and score the outputs:

```bash
export GRIDSTREAM_DATABASE=data/gridstream.duckdb
export GRIDSTREAM_RAW_DIR=data/raw
gridstream backfill --start 2026-10-01 --end 2026-11-07 \
  --datasets demand_forecast actual_demand wholesale_prices --interval 3
dbt source freshness --project-dir dbt --profiles-dir dbt
dbt build --project-dir dbt --profiles-dir dbt
gridstream forecast --area 'CA ISO-TAC'
gridstream anomalies --dataset all
streamlit run src/gridstream/dashboard.py
```

The backfill makes one CAISO request per selected dataset and trade date; start with a smaller range to confirm endpoint availability and allow time for OASIS responses. The example dates are a bounded command template and may need to be adjusted to dates currently available from OASIS. CAISO's published history and late/revised actuals limit the available forecast training window; report the actual run's date range and metrics when demonstrating the project. Compose's DuckDB lives in a named container volume; host-run dashboard commands use the host database path, so use the same `GRIDSTREAM_DATABASE` for local ingestion, dbt, forecasting, anomaly detection, and Streamlit.

## Data quality and tests

`gridstream quality` persists critical and warning results in `ops.quality_results`. Checks cover empty data, duplicate primary keys, nulls, finite values, positive intervals, Pacific trade-date assignment, hourly completeness accounting for DST, ingestion metadata, and freshness. Incomplete intervals and stale-but-present data are warnings; invalid data or absent successful metadata fail the command. Schema changes that remove expected CSV fields fail parsing rather than being silently accepted.

```bash
pytest
ruff check src tests airflow/dags
dbt parse --project-dir dbt --profiles-dir dbt --no-partial-parse
```

Tests use deterministic ZIP/CSV fixtures for ingestion, leakage-safe forecasting, model persistence, seasonal anomaly history, dbt mart values, and dashboard query helpers; no unbounded live API requests run in CI. GitHub Actions installs the complete local analytics/dashboard extras and runs unit/integration tests, lint, dbt parse, and Airflow DAG import validation.

## Troubleshooting and limits

- HTTP 429 and transient server/network failures use bounded exponential retries. Reduce request frequency or retry later if OASIS is unavailable.
- A valid trade date can contain no results during CAISO outages or before publication; the ingestion rejects empty reports and records failures.
- LMP ingestion intentionally queries one configured node at a time; all-node price downloads can be very large.
- Keep every historical range finite and start with a small range. Multi-dataset backfills make one source request per selected dataset/trade date, and each date is independently recorded for skip/retry behavior.
- DuckDB is a single-file local analytical store, not a multi-writer distributed database. Airflow serializes task execution; avoid simultaneous external CLI writers while Airflow is operating.
- Price schema parsing accepts the documented report's interval, node, type, and value columns and will fail closed on incompatible CSV schemas.
- This is a local portfolio platform. It does not yet provide cloud deployment, alert delivery, role-based data access, or automated API quota discovery.

## Roadmap

See [ROADMAP.md](ROADMAP.md) for completed MVP scope and longer-term enhancements.
