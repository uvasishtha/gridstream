# GridStream

GridStream ingests CAISO OASIS data into DuckDB and builds documented dbt analyses. Phase 2 preserves the Phase 1 forecast command and adds bounded backfills, missing-date recovery, actual demand, day-ahead hub LMP prices, data-quality history, Airflow orchestration, and local Docker services.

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

Python 3.11 or newer is required for core ingestion. Use Python 3.12 for local dbt and Airflow runs; Airflow is pinned to a Python 3.12 container. The host's Python 3.14 can run GridStream core and tests, but dbt's pinned dependencies currently require Python 3.12.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
pytest
ruff check src tests
```

For local dbt commands, install the analytics extra in a Python 3.12 environment with `python -m pip install -e '.[dev,analytics]'`.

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

Models provide hourly and daily demand, forecast-versus-actual joins, MAE/RMSE by trade date and area, day-ahead price trends by node, analytical peak/off-peak demand, and separate regional area rows. `mart_daily_demand` filters to `CA ISO-TAC` to avoid overlapping geographic double counting. Forecast errors are emitted only where forecast and actual interval/area keys match.

## Data quality and tests

`gridstream quality` persists critical and warning results in `ops.quality_results`. Checks cover empty data, duplicate primary keys, nulls, finite values, positive intervals, Pacific trade-date assignment, hourly completeness accounting for DST, ingestion metadata, and freshness. Incomplete intervals and stale-but-present data are warnings; invalid data or absent successful metadata fail the command. Schema changes that remove expected CSV fields fail parsing rather than being silently accepted.

```bash
pytest
ruff check src tests
dbt parse --project-dir dbt --profiles-dir dbt --no-partial-parse
```

Tests use deterministic ZIP/CSV fixtures and injected fetchers; no unbounded or historical live API requests are run by CI. GitHub Actions runs unit tests, lint, dbt parse, and Airflow DAG import validation.

## Troubleshooting and limits

- HTTP 429 and transient server/network failures use bounded exponential retries. Reduce request frequency or retry later if OASIS is unavailable.
- A valid trade date can contain no results during CAISO outages or before publication; the ingestion rejects empty reports and records failures.
- LMP ingestion intentionally queries one configured node at a time; all-node price downloads can be very large.
- Keep every historical range finite and start with a small range. Multi-dataset backfills make one source request per selected dataset/trade date, and each date is independently recorded for skip/retry behavior.
- DuckDB is a single-file local analytical store, not a multi-writer distributed database. Airflow serializes task execution; avoid simultaneous external CLI writers while Airflow is operating.
- Price schema parsing accepts the documented report's interval, node, type, and value columns and will fail closed on incompatible CSV schemas.
- This is a local portfolio platform. It does not yet provide cloud deployment, alert delivery, role-based data access, or automated API quota discovery.

## Roadmap

See [ROADMAP.md](ROADMAP.md) for forecasting and anomaly-detection follow-on work.
