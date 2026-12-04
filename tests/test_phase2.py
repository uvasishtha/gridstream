from datetime import date, datetime
import io
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb
import pytest

from gridstream.pipeline import run_backfill, run_incremental
from gridstream.quality import _hours_in_trade_day, validate_dataset
from gridstream.sources import build_lmp_url, parse_price_archive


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


def test_lmp_accepts_negative_prices_and_url_selects_documented_node():
    start = "2025-04-15T07:00:00Z"
    end = "2025-04-15T08:00:00Z"
    body = archive(f"INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,PNODE_ID,LMP_TYPE,MW\n{start},{end},TH_SP15_GEN-APND,LMP,-12.5\n")
    [record] = parse_price_archive(body)
    assert record.price_per_mwh == -12.5
    url = build_lmp_url(datetime.fromisoformat(start.replace("Z", "+00:00")),
                        datetime.fromisoformat(end.replace("Z", "+00:00")))
    assert "queryname=PRC_LMP" in url
    assert "node=TH_SP15_GEN-APND" in url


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
