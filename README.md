# GridStream

GridStream is a production-style data engineering and load forecasting portfolio project for California's electricity grid. Phase 1 establishes a local, repeatable path from an official public data source into validated analytical tables.

## Current implementation

- Ingests CAISO OASIS day-ahead system demand forecasts (`SLD_FCST`, `DAM`) one California trade date at a time.
- Archives the original ZIP under `data/raw/caiso/` and stores its bytes, SHA-256, and request metadata in `raw.caiso_responses`.
- Parses interval timestamps as UTC and stores each CAISO forecast area explicitly in `analytics.demand_forecast`, with demand in MW.
- Uses interval start, market run, and area as a primary key, making repeated ingestion idempotent and updates replaceable.
- Includes bounded retry handling for transient HTTP/network failures, structured standard-library logging, input validation, and unit tests.

The source query and response format follow CAISO's official [OASIS FAQ](https://www.caiso.com/documents/oasis-frequently-asked-questions.pdf), which documents the demand forecast query and says most reports retain 39 months of data. CAISO describes OASIS as market output; it may not match telemetry-based Today's Outlook. The API is publicly queryable and the documented query has no API key parameter. Respect report-specific date limits; GridStream requests a single trade day. CAISO's [API terms](https://www.caiso.com/privacy-terms-of-use) prohibit excessive or adverse use and reserve suspension rights; they do not specify a numeric public request quota. This client makes a single request per date and retries transient failures at most twice after the initial attempt. Attribute the data to the California ISO and review the current terms before redistribution.

EIA's API offers hourly balancing-authority demand and generation history, but requires a free registered API key; it is a candidate follow-on integration once credentials are configured. Open-Meteo is a future weather source. No data is simulated.

## Architecture

```text
CAISO OASIS SingleZip (HTTPS, one California trade day)
    -> fetch/retry and ZIP/CSV/schema validation
    -> data/raw/caiso/*.zip + raw.caiso_responses (source archive)
    -> analytics.demand_forecast (UTC timestamps, MW, deduplicated key)
```

DuckDB is embedded and file-backed for simple local reproducibility. Raw and normalized data are separated logically in schemas and physically for the archived source payload; normalized rows use a primary key and `INSERT OR REPLACE` so re-fetches can incorporate CAISO revisions. A single-day request avoids undocumented bulk assumptions and handles daylight-saving trade dates by constructing Pacific-midnight boundaries then converting them to UTC.

## Setup and commands

Python 3.11+ is required.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
pytest
gridstream --date 2025-04-15
```

The default date is two days before the local current date. Select a specific trade date with `--date YYYY-MM-DD`. Configuration is available through `GRIDSTREAM_DATABASE`, `GRIDSTREAM_RAW_DIR`, and `GRIDSTREAM_LOG_LEVEL`. No credentials are required. Use Python to inspect the database:

```python
import duckdb
con = duckdb.connect("data/gridstream.duckdb", read_only=True)
print(con.sql("SELECT * FROM analytics.demand_forecast ORDER BY interval_start").df())
```

## Data quality and operational behavior

The live CAISO response for 2025-04-15 contained 816 rows: 24 hourly intervals for each of 34 `TAC_AREA_NAME` values. The normalized table retains all areas instead of collapsing same-time records; downstream consumers should select a clearly defined area (for example `CA ISO-TAC`) and avoid summing overlapping geography without checking CAISO semantics. The ingestion validates ZIP/CSV shape, required interval, area, and forecast columns, parseable timestamps, positive interval duration, and nonnegative forecast MW. Timestamp-naive CAISO GMT values are interpreted as UTC. HTTP 429 and transient 5xx/network/timeouts are retried up to three attempts with exponential backoff. Failures are raised with context and logged; no empty successful run is silently accepted. A raw archive is retained for each fetched date and overwritten on refetch, while the DuckDB raw row is keyed by query/date/run.

## Roadmap

See [ROADMAP.md](ROADMAP.md) for planned phases. Current scope deliberately excludes dashboard, dbt, Kafka, Airflow, cloud storage, Terraform, and model training until the ingestion foundation and data contracts are proven.

