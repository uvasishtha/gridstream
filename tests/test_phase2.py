import io
from datetime import date, datetime, timedelta
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb
import pytest

from gridstream.db import initialize_database
from gridstream.pipeline import run_backfill, run_incremental
from gridstream.quality import _hours_in_trade_day, validate_dataset
from gridstream.sources import build_lmp_url, ingest_actual_demand, ingest_lmp, parse_price_archive


def test_initialize_database_is_idempotent_and_preserves_existing_rows(tmp_path):
    db = tmp_path / "legacy.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE SCHEMA analytics")
    con.execute("CREATE TABLE analytics.keep_me(value INTEGER)")
    con.execute("INSERT INTO analytics.keep_me VALUES (42)")
    con.close()

    for _ in range(2):
        initialize_database(db).close()

    con = duckdb.connect(str(db), read_only=True)
    assert con.execute("SELECT value FROM analytics.keep_me").fetchone() == (42,)
    assert con.execute("""SELECT table_name FROM information_schema.tables
        WHERE table_schema='ops' ORDER BY table_name""").fetchall() == [
            ("failed_ingestions",), ("ingestion_metadata",), ("pipeline_runs",),
            ("quality_results",),
        ]
    assert {row[1] for row in con.execute("PRAGMA table_info('ops.ingestion_metadata')").fetchall()} == {
        "dataset", "trade_date", "status", "records_processed", "last_success_at", "last_error",
    }
    con.close()


def test_backfill_initializes_legacy_database_and_tracks_metadata(tmp_path):
    db = tmp_path / "legacy.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE SCHEMA analytics")
    con.execute("CREATE TABLE analytics.existing(value INTEGER)")
    con.execute("INSERT INTO analytics.existing VALUES (7)")
    con.close()

    def fail_ingestion(*_args):
        raise RuntimeError("fixture failure")

    result = run_backfill(
        date(2025, 1, 2), date(2025, 1, 2), db, tmp_path / "raw",
        request_interval_seconds=0, ingest=fail_ingestion,
    )
    con = duckdb.connect(str(db), read_only=True)
    assert result.failed_dates == (date(2025, 1, 2),)
    assert con.execute("SELECT value FROM analytics.existing").fetchone() == (7,)
    assert con.execute("""SELECT status, records_processed, last_error
        FROM ops.ingestion_metadata WHERE dataset='demand_forecast' AND trade_date='2025-01-02'""").fetchone() == (
            "failed", 0, "fixture failure",
        )
    assert con.execute("""SELECT attempts, error FROM ops.failed_ingestions
        WHERE dataset='demand_forecast' AND trade_date='2025-01-02'""").fetchone() == (
            1, "fixture failure",
        )
    assert con.execute("SELECT status FROM ops.pipeline_runs").fetchone() == ("failed",)
    con.close()


def test_backfill_retry_failed_only_calls_failed_dates_not_successful_dates(tmp_path):
    db = tmp_path / "existing-run.duckdb"
    initialize_database(db).close()
    start = date(2025, 1, 1)
    days = [start + timedelta(days=offset) for offset in range(30)]
    failed_days = tuple(days[::3])
    con = duckdb.connect(str(db))
    con.executemany(
        """INSERT INTO ops.ingestion_metadata
        (dataset, trade_date, status, records_processed, last_success_at, last_error)
        VALUES ('demand_forecast', ?, ?, 1, now(), ?)""",
        [(day, "failed" if day in failed_days else "success",
          "fixture failure" if day in failed_days else None) for day in days],
    )
    con.executemany(
        """INSERT INTO ops.failed_ingestions (dataset, trade_date, failed_at, error, attempts)
        VALUES ('demand_forecast', ?, now(), 'fixture failure', 1)""",
        [(day,) for day in failed_days],
    )
    con.close()

    called = []

    def retry(day, database_path, _raw_dir):
        called.append(day)
        con = duckdb.connect(str(database_path))
        con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
            VALUES ('demand_forecast', ?, 'success', 1, now(), NULL)""", [day])
        con.execute("DELETE FROM ops.failed_ingestions WHERE dataset='demand_forecast' AND trade_date=?", [day])
        con.close()
        return 1

    result = run_backfill(
        days[0], days[-1], db, tmp_path / "raw", request_interval_seconds=0,
        retry_failed_only=True, ingesters={"demand_forecast": retry},
    )
    assert tuple(called) == failed_days
    assert result.successful_dates == failed_days
    assert result.records_processed == len(failed_days)


def archive(csv_text: str) -> bytes:
    buffer = io.BytesIO()
    with ZipFile(buffer, "w", ZIP_DEFLATED) as zipped:
        zipped.writestr("report.csv", csv_text)
    return buffer.getvalue()


def test_backfill_continues_and_records_failure_then_retry(tmp_path):
    db = tmp_path / "gridstream.duckdb"
    calls = []

    def ingest(day, database_path, raw_dir, market_run_id):
        calls.append(day)
        if day == date(2025, 1, 2) and calls.count(day) == 1:
            raise RuntimeError("temporary failure")
        con = duckdb.connect(str(database_path))
        from gridstream.db import initialize_schema
        initialize_schema(con)
        con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
            VALUES ('demand_forecast', ?, 'success', 1, now(), NULL)""", [day])
        con.close()
        return 1

    first = run_backfill(date(2025, 1, 1), date(2025, 1, 3), db, tmp_path / "raw",
                         request_interval_seconds=0, ingest=ingest)
    assert first.successful_dates == (date(2025, 1, 1), date(2025, 1, 3))
    assert first.failed_dates == (date(2025, 1, 2),)
    second = run_backfill(date(2025, 1, 1), date(2025, 1, 3), db, tmp_path / "raw",
                          request_interval_seconds=0, retry_failed_only=True, ingest=ingest)
    assert second.successful_dates == (date(2025, 1, 2),)
    assert calls == [date(2025, 1, 1), date(2025, 1, 2), date(2025, 1, 3), date(2025, 1, 2)]


def test_incremental_selects_only_missing_dates(tmp_path):
    db = tmp_path / "gridstream.duckdb"
    def ingest(day, database_path, *_args):
        con = duckdb.connect(str(database_path))
        from gridstream.db import initialize_schema
        initialize_schema(con)
        con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
            VALUES ('demand_forecast', ?, 'success', 1, now(), NULL)""", [day])
        con.close()
        return 1
    run_backfill(date(2025, 1, 1), date(2025, 1, 2), db, tmp_path / "raw",
                 request_interval_seconds=0, ingest=ingest)
    done = run_incremental(date(2025, 1, 3), 2, db, tmp_path / "raw",
                           request_interval_seconds=0, ingest=ingest)
    assert done.successful_dates == (date(2025, 1, 3),)


def test_incremental_tracks_all_sources_and_skips_completed_dates(tmp_path):
    db = tmp_path / "gridstream.duckdb"
    datasets = ("demand_forecast", "actual_demand", "wholesale_prices")
    def client(dataset):
        def ingest(day, database_path, _raw_dir):
            con = duckdb.connect(str(database_path))
            from gridstream.db import initialize_schema
            initialize_schema(con)
            con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
                VALUES (?, ?, 'success', 1, now(), NULL)""", [dataset, day])
            con.close()
            return 1
        return ingest
    clients = {dataset: client(dataset) for dataset in datasets}
    done = run_backfill(date(2025, 1, 1), date(2025, 1, 1), db, tmp_path / "raw",
                        request_interval_seconds=0, datasets=datasets, ingesters=clients)
    assert done.records_processed == 3
    skipped = run_backfill(date(2025, 1, 1), date(2025, 1, 1), db, tmp_path / "raw",
                           request_interval_seconds=0, datasets=datasets,
                           ingesters={name: lambda *_: pytest.fail("successful source was fetched again") for name in datasets})
    assert skipped.successful_dates == ()


def test_lmp_accepts_negative_prices_and_url_selects_documented_node():
    start = "2025-04-15T07:00:00Z"
    end = "2025-04-15T08:00:00Z"
    body = archive(f"INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,PNODE_ID,LMP_TYPE,MW\n{start},{end},TH_SP15_GEN-APND,LMP,-12.5\n")
    [record] = parse_price_archive(body)
    assert record.price_per_mwh == -12.5
    url = build_lmp_url(datetime.fromisoformat(start), datetime.fromisoformat(end))
    assert "queryname=PRC_LMP" in url
    assert "node=TH_SP15_GEN-APND" in url


def test_actual_and_lmp_clients_store_normalized_rows_transactionally(tmp_path):
    actual_body = archive(
        "INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,TAC_AREA_NAME,MW\n"
        "2025-04-15T07:00:00Z,2025-04-15T08:00:00Z,CA ISO-TAC,21000\n"
    )
    lmp_body = archive(
        "INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,PNODE_ID,LMP_TYPE,MW\n"
        "2025-04-15T07:00:00Z,2025-04-15T08:00:00Z,TH_SP15_GEN-APND,LMP,-2.5\n"
    )
    db = tmp_path / "gridstream.duckdb"
    assert ingest_actual_demand(date(2025, 4, 15), db, tmp_path / "raw", lambda _url: actual_body) == 1
    assert ingest_lmp(date(2025, 4, 15), db, tmp_path / "raw", fetcher=lambda _url: lmp_body) == 1
    con = duckdb.connect(str(db), read_only=True)
    assert con.execute("SELECT demand_mw FROM analytics.actual_demand").fetchone()[0] == 21000
    assert con.execute("SELECT price_per_mwh FROM analytics.wholesale_prices").fetchone()[0] == -2.5
    assert con.execute("SELECT count(*) FROM raw.caiso_responses").fetchone()[0] == 2
    con.close()


@pytest.mark.parametrize(("day", "hours"), [(date(2025, 3, 9), 23), (date(2025, 11, 2), 25)])
def test_quality_frequency_accounts_for_dst(day, hours):
    assert _hours_in_trade_day(day) == hours


def test_empty_dataset_quality_is_critical_and_persisted(tmp_path):
    db = tmp_path / "gridstream.duckdb"
    report = validate_dataset("demand_forecast", date(2025, 1, 1), str(db))
    assert report.passed is False
    con = duckdb.connect(str(db), read_only=True)
    assert con.execute("SELECT count(*) FROM ops.quality_results").fetchone()[0] >= 5
    con.close()
