# GridStream roadmap

## Phase 1 — ingestion foundation

- [x] Python package, DuckDB schemas, CLI, and CI workflow
- [x] CAISO OASIS demand forecast ingestion with UTC timestamps and MW units
- [x] Raw ZIP archival, request metadata, validation, retries, and idempotent loading
- [ ] Run against the live CAISO endpoint and inspect published data in the target environment

## Phase 2 — reliable analytical platform

- [x] Actual demand and day-ahead LMP ingestion
- [x] Bounded backfill, incremental ingestion, failed-date recovery, and quality history
- [x] DuckDB raw, analytics, and operations schemas
- [x] dbt staging, intermediate, and analytical marts
- [x] Airflow DAGs and Docker Compose definitions for local orchestration
- [x] Python 3.12 tests, lint, dbt parse, and Airflow DAG import checks pass locally
- [ ] Build and start the Compose services, then verify Airflow and PostgreSQL health; blocked locally because the Docker engine is unavailable

## Phase 3 — proposed portfolio MVP (awaiting agreement)

Keep the project local and data-backed. Build a Streamlit dashboard over DuckDB and dbt outputs, with:

- Actual demand versus day-ahead forecast, forecast error over time, demand patterns by hour and day, and price trends and volatility
- Date, area, and price-node filters, clear units and time-zone handling, and explanations of CAISO data limits
- Explainable demand and price anomaly flags based on historical seasonal behavior
- A reproducible short-horizon demand forecasting workflow that compares a seasonal baseline with one tree-based model using time-ordered validation
- Forecast runs, metrics, and model metadata recorded in DuckDB, with tests for feature generation, leakage prevention, evaluation, and dashboard queries
- Setup instructions, architecture diagram, representative screenshots, and a compact demo workflow using real CAISO data

### Proposed local architecture

```text
CAISO OASIS → existing ingestion → DuckDB → dbt marts → Streamlit dashboard
                                      ├── demand model and evaluation results
                                      └── anomaly flags and quality context
```

The dashboard should run as a simple local command. Keep Airflow available for scheduled ingestion and transformations, while allowing the dashboard and model workflow to run independently. No cloud deployment is needed for the initial portfolio release.

## Longer-term enhancements

- Add weather features after the initial demand model has a documented baseline
- Evaluate probabilistic forecasts and performance across seasons and forecast horizons
- Add reviewed notifications or monitoring for stale data and anomalies
- Consider hosted deployment only after the local MVP is complete and useful

