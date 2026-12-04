from datetime import date, datetime, timezone
import io
from zipfile import ZIP_DEFLATED, ZipFile

import pytest
import duckdb

from gridstream.caiso import IngestionError, build_url, ingest_trade_date, parse_archive, request_window


def archive(csv_text: str) -> bytes:
    buffer = io.BytesIO()
    with ZipFile(buffer, "w", ZIP_DEFLATED) as zipped:
        zipped.writestr("report.csv", csv_text)
    return buffer.getvalue()


def test_request_window_is_california_day_in_utc():
    start, end = request_window(date(2025, 1, 15))
    assert start == datetime(2025, 1, 15, 8, tzinfo=timezone.utc)
    assert end == datetime(2025, 1, 16, 8, tzinfo=timezone.utc)


def test_request_window_accounts_for_daylight_saving():
    start, end = request_window(date(2025, 3, 9))
    assert (end - start).total_seconds() == 23 * 3600


def test_url_uses_documented_endpoint_and_parameters():
    start, end = request_window(date(2025, 4, 15))
    url = build_url(start, end)
    assert url.startswith("https://oasis.caiso.com/oasisapi/SingleZip?")
    assert "queryname=SLD_FCST" in url
    assert "market_run_id=DAM" in url
    # April is daylight time in California (UTC-7).
    assert "startdatetime=20250415T07%3A00-0000" in url


def test_parse_archive_normalizes_timestamps_and_units_are_mw():
    raw = archive(
        "INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,TAC_AREA_NAME,MW\n"
        "2025-04-15T08:00:00,2025-04-15T09:00:00,CA ISO-TAC,22500.5\n"
    )
    [record] = parse_archive(raw)
    assert record.interval_start == datetime(2025, 4, 15, 8, tzinfo=timezone.utc)
    assert record.demand_mw == 22500.5
    assert record.market_run_id == "DAM"
    assert record.area == "CA ISO-TAC"


def test_parse_rejects_negative_demand():
    raw = archive(
        "INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,TAC_AREA_NAME,MW\n"
        "2025-04-15T08:00:00,2025-04-15T09:00:00,CA ISO-TAC,-1\n"
    )
    with pytest.raises(IngestionError, match="negative demand"):
        parse_archive(raw)


def test_parse_rejects_non_zip_payload():
    with pytest.raises(IngestionError, match="valid ZIP"):
        parse_archive(b"not a zip")


def test_ingestion_is_idempotent_and_preserves_areas(tmp_path):
    raw = archive(
        "INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,TAC_AREA_NAME,MW\n"
        "2025-04-15T07:00:00Z,2025-04-15T08:00:00Z,CA ISO-TAC,22000\n"
        "2025-04-15T07:00:00Z,2025-04-15T08:00:00Z,PGE-TAC,12000\n"
    )
    database = tmp_path / "gridstream.duckdb"
    raw_dir = tmp_path / "raw"
    fetcher = lambda _url: raw

    assert ingest_trade_date(date(2025, 4, 15), database, raw_dir, fetcher=fetcher) == 2
    assert ingest_trade_date(date(2025, 4, 15), database, raw_dir, fetcher=fetcher) == 2

    con = duckdb.connect(str(database), read_only=True)
    assert con.execute("SELECT count(*) FROM raw.caiso_responses").fetchone()[0] == 1
    assert con.execute("SELECT count(*) FROM analytics.demand_forecast").fetchone()[0] == 2
    assert con.execute("SELECT count(DISTINCT area) FROM analytics.demand_forecast").fetchone()[0] == 2
    con.close()

