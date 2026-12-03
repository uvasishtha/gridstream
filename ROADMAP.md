# GridStream roadmap

## Phase 1 — Foundation (current)

- [x] Repository/package layout, isolated Python environment, DuckDB raw and analytics schemas
- [x] CAISO OASIS demand forecast integration with daily incremental/idempotent ingestion
- [x] Raw ZIP retention, UTC/MW normalization, validation, logging, retries
- [x] Unit tests and GitHub Actions test workflow
- [ ] Execute a live CAISO ingestion and inspect resulting records in an unrestricted network environment

## Phase 2 — Reliable analytical data

- Add CAISO actual demand and renewable generation or EIA balancing-authority hourly actuals.
- Add schema/version evolution, ingestion-run audit records, late-arriving revision handling, and freshness/completeness checks.
- Establish dbt models and documented analytical contracts after source data semantics are confirmed.
- Benchmark interval ingest throughput and query performance on a defined history window.

## Phase 3 — Forecasting and anomaly detection

- Build reproducible time-based train/validation splits and seasonal baselines before ML models.
- Add demand forecasting with error metrics by horizon and season; persist model metadata and forecasts.
- Add anomaly detection with explainable thresholds and reviewed alert outputs.

## Phase 4 — Orchestration and streaming

- Add Airflow orchestration for backfills, retries, freshness monitoring, and dependency-aware transforms.
- Add Kafka only when a real streaming feed and latency objective justify it.
- Containerize the pipeline and local services with Docker Compose.

## Phase 5 — Cloud and serving

- Add S3 data lake layout and Terraform-managed AWS infrastructure with least-privilege IAM.
- Add FastAPI serving endpoints and a lightweight Streamlit analytics interface.
- Add deployment workflows, operational dashboards, and cost/performance budgets.

