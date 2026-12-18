"""CAISO OASIS day-ahead system demand forecast client."""

from __future__ import annotations

import csv
import hashlib
import io
import logging
import math
import time as time_module
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zipfile import BadZipFile, ZipFile

from gridstream.db import connect

LOGGER = logging.getLogger(__name__)
BASE_URL = "https://oasis.caiso.com/oasisapi/SingleZip"
SOURCE = "CAISO OASIS SLD_FCST"
MAX_ATTEMPTS = 5
RETRYABLE_STATUS = {429, 500, 502, 503, 504}
RETRY_BACKOFF_SECONDS = 5.0
MAX_RETRY_DELAY_SECONDS = 300.0


class IngestionError(RuntimeError):
    """Raised when CAISO data cannot be retrieved or validated."""


@dataclass(frozen=True)
class DemandRecord:
    interval_start: datetime
    interval_end: datetime
    market_run_id: str
    area: str
    demand_mw: float


def request_window(trade_date: date) -> tuple[datetime, datetime]:
    """Return one California trade day expressed as its UTC interval."""
    # CAISO trade days use Pacific midnight; this dataset is requested in GMT.
    from zoneinfo import ZoneInfo

    start = datetime.combine(trade_date, time.min, ZoneInfo("America/Los_Angeles"))
    end = datetime.combine(trade_date + timedelta(days=1), time.min, ZoneInfo("America/Los_Angeles"))
    return start.astimezone(UTC), end.astimezone(UTC)


def build_url(start: datetime, end: datetime, market_run_id: str = "DAM") -> str:
    params = {
        "queryname": "SLD_FCST",
        "market_run_id": market_run_id,
        "resultformat": "6",
        "startdatetime": start.strftime("%Y%m%dT%H:%M-0000"),
        "enddatetime": end.strftime("%Y%m%dT%H:%M-0000"),
        "version": "1",
    }
    return f"{BASE_URL}?{urlencode(params)}"


def _retry_delay(attempt: int, retry_after: str | None = None) -> float:
    """Honor Retry-After, or use bounded exponential backoff when it is absent."""
    if retry_after:
        try:
            delay = float(retry_after)
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(retry_after)
                if retry_at.tzinfo is None:
                    retry_at = retry_at.replace(tzinfo=UTC)
                delay = (retry_at - datetime.now(UTC)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                delay = 0.0
        if math.isfinite(delay) and delay > 0:
            return delay
    return min(RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)), MAX_RETRY_DELAY_SECONDS)


def fetch_archive(url: str, timeout: float = 30.0, attempts: int = MAX_ATTEMPTS) -> bytes:
    """Fetch a CAISO ZIP response with bounded retries and rate-limit backoff."""
    for attempt in range(1, attempts + 1):
        retry_after = None
        try:
            request = Request(url, headers={"User-Agent": "GridStream/0.1 (public data ingestion)"})
            with urlopen(request, timeout=timeout) as response:
                body = response.read()
            if not body.startswith(b"PK\x03\x04"):
                raise IngestionError("CAISO response was not a ZIP archive")
            return body
        except HTTPError as exc:
            if exc.code not in RETRYABLE_STATUS or attempt == attempts:
                raise IngestionError(f"CAISO request failed with HTTP {exc.code}") from exc
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            LOGGER.warning("Retrying CAISO request after HTTP %s (attempt %s/%s)", exc.code, attempt, attempts)
        except URLError as exc:
            if attempt == attempts:
                raise IngestionError(f"CAISO request failed: {exc.reason}") from exc
            LOGGER.warning("Retrying CAISO request after network error (attempt %s/%s)", attempt, attempts)
        except TimeoutError as exc:
            if attempt == attempts:
                raise IngestionError("CAISO request timed out") from exc
            LOGGER.warning("Retrying CAISO request after timeout (attempt %s/%s)", attempt, attempts)
        if attempt < attempts:
            delay = _retry_delay(attempt, retry_after)
            LOGGER.info("Waiting %.1f seconds before retrying CAISO request", delay)
            time_module.sleep(delay)
    raise IngestionError("CAISO request exhausted retries")


def _column(fieldnames: list[str], candidates: Iterable[str]) -> str:
    normalized = {name.strip().upper(): name for name in fieldnames if name}
    for candidate in candidates:
        if candidate in normalized:
            return normalized[candidate]
    raise IngestionError(f"CAISO CSV is missing required column; expected one of {tuple(candidates)}")


def parse_archive(payload: bytes, market_run_id: str = "DAM") -> list[DemandRecord]:
    """Parse the CSV member from a CAISO OASIS ZIP response and validate rows."""
    try:
        with ZipFile(io.BytesIO(payload)) as archive:
            names = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            if not names:
                raise IngestionError("CAISO ZIP archive contains no CSV member")
            csv_bytes = archive.read(names[0])
    except BadZipFile as exc:
        raise IngestionError("CAISO response is not a valid ZIP archive") from exc
    text = csv_bytes.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise IngestionError("CAISO CSV has no header")
    start_col = _column(reader.fieldnames, ("INTERVALSTARTTIME_GMT", "INTERVAL_START_GMT", "INTERVALSTARTTIME"))
    end_col = _column(reader.fieldnames, ("INTERVALENDTIME_GMT", "INTERVAL_END_GMT", "INTERVALENDTIME"))
    demand_col = _column(reader.fieldnames, ("MW", "OPERATIONAL_FCST", "DEMAND_MW", "VALUE"))
    area_col = _column(reader.fieldnames, ("TAC_AREA_NAME", "AREA", "REGION"))
    records: list[DemandRecord] = []
    for line, row in enumerate(reader, start=2):
        try:
            start = _parse_timestamp(row[start_col])
            end = _parse_timestamp(row[end_col])
            demand = float(row[demand_col])
        except (ValueError, TypeError, KeyError) as exc:
            raise IngestionError(f"Invalid CAISO row at CSV line {line}") from exc
        if end <= start or not math.isfinite(demand) or demand < 0:
            raise IngestionError(f"Invalid interval or negative demand at CSV line {line}")
        area = (row[area_col] or "").strip()
        if not area:
            raise IngestionError(f"Missing area at CSV line {line}")
        records.append(DemandRecord(start, end, market_run_id, area, demand))
    if not records:
        raise IngestionError("CAISO CSV contains no demand records")
    return records


def _parse_timestamp(value: str) -> datetime:
    value = value.strip()
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        # CAISO GMT columns may be serialized without a UTC suffix.
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def ingest_trade_date(
    trade_date: date,
    database_path: Path | str = "data/gridstream.duckdb",
    raw_dir: Path | str = "data/raw",
    market_run_id: str = "DAM",
    fetcher: Callable[[str], bytes] = fetch_archive,
) -> int:
    """Fetch one California trade date and idempotently upsert its forecast rows."""
    start, end = request_window(trade_date)
    url = build_url(start, end, market_run_id)
    payload = fetcher(url)
    records = parse_archive(payload, market_run_id)
    digest = hashlib.sha256(payload).hexdigest()
    request_key = f"SLD_FCST:{market_run_id}:{start.isoformat()}:{end.isoformat()}"
    fetched_at = datetime.now(UTC)
    raw_path = Path(raw_dir) / "caiso" / f"sld_fcst_{market_run_id}_{trade_date.isoformat()}.zip"
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_bytes(payload)

    connection = connect(database_path)
    try:
        connection.execute("BEGIN TRANSACTION")
        connection.execute(
            """INSERT OR REPLACE INTO raw.caiso_responses
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            [request_key, SOURCE, start, end, fetched_at, str(raw_path), digest, payload],
        )
        connection.executemany(
            """INSERT OR REPLACE INTO analytics.demand_forecast
            VALUES (?, ?, ?, ?, ?, ?, ?)""",
            [(r.interval_start, r.interval_end, r.market_run_id, r.area, r.demand_mw, SOURCE, fetched_at)
             for r in records],
        )
        connection.execute(
            """INSERT OR REPLACE INTO ops.ingestion_metadata
            VALUES ('demand_forecast', ?, 'success', ?, ?, NULL)""",
            [trade_date, len(records), fetched_at],
        )
        connection.execute("DELETE FROM ops.failed_ingestions WHERE dataset='demand_forecast' AND trade_date=?", [trade_date])
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()
    LOGGER.info("Ingested %d CAISO demand forecast intervals for %s", len(records), trade_date)
    return len(records)

