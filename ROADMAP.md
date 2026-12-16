# GridStream roadmap

## Phase 1 — ingestion foundation

- [x] Python package, DuckDB schemas, CLI, and CI workflow
- [x] CAISO OASIS demand forecast ingestion with UTC timestamps and MW units
- [x] Raw ZIP archival, request metadata, validation, retries, and idempotent loading
- [x] Run against the live CAISO endpoint and inspect published data in the target environment

## Phase 2 — reliable analytical platform

- [x] Actual demand and day-ahead LMP ingestion
- [x] Bounded backfill, incremental ingestion, failed-date recovery, and quality history
- [x] DuckDB raw, analytics, and operations schemas
- [x] dbt staging, intermediate, and analytical marts
- [x] Airflow DAGs and Docker Compose definitions for local orchestration
- [x] Python 3.12 tests, lint, dbt parse, and Airflow DAG import checks pass locally
- [x] Build and start the Compose services, then verify Airflow, PostgreSQL, scheduler health, and the live dbt task

## Phase 3 — local portfolio MVP (in progress)

Keep the project local and data-backed. Build a Streamlit dashboard over DuckDB and dbt outputs, with:

- [x] Add DuckDB/dbt actual-demand profiles, matched forecast accuracy, and hourly/daily price volatility marts
- [x] Add a recursive 24-hour demand forecast and seven-day time-ordered evaluation, comparing weekly seasonal naive with a fixed-seed random forest
- [x] Persist run metadata, model metrics, holdout/future predictions, and model parameters to DuckDB
- [x] Detect explainable demand and price anomalies against prior Pacific hour-of-week history
- [x] Build a filtered Streamlit dashboard over dbt and DuckDB analytical outputs, including empty states
- [x] Add unit, integration, and dbt tests for features, recursive evaluation, anomalies, marts, and dashboard queries
- [x] Document clean local setup, reproducible commands, model semantics, and data limitations
- [x] Validate a 36-day live CAISO backfill, dbt transformations, model outputs, anomaly results, and dashboard queries
- [ ] Capture a representative browser screenshot for the README
- [ ] Publish the completed Phase 3 branch and review GitHub Actions results

### Proposed local architecture

```text
CAISO OASIS → existing ingestion → DuckDB → dbt marts → Streamlit dashboard
                                      ├── demand model and evaluation results
                                      └── anomaly flags and quality context
```

The dashboard runs as a simple local command. Keep Airflow available for scheduled ingestion and transformations, while allowing the dashboard and model workflow to run independently. No cloud deployment is needed for the initial portfolio release.

## Longer-term enhancements

- Add weather features after the initial demand model has a documented baseline
- Evaluate probabilistic forecasts and performance across seasons and forecast horizons
- Add reviewed notifications or monitoring for stale data and anomalies
- Consider hosted deployment only after the local MVP is complete and useful

