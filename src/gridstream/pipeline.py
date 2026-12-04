"""Bounded historical and incremental ingestion orchestration."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import logging
from pathlib import Path
import time
from typing import Callable
from uuid import uuid4

import duckdb

from gridstream.caiso import ingest_trade_date
from gridstream.db import connect

LOGGER = logging.getLogger(__name__)
UTC = timezone.utc


@dataclass(frozen=True)
class IngestionSummary:
    run_id: str
    successful_dates: tuple[date, ...]
    failed_dates: tuple[date, ...]
    records_processed: int
    duration_seconds: float


def _all_dates(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError("end date must be on or after start date")
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


def run_backfill(
    start: date,
    end: date,
    database_path: Path | str = "data/gridstream.duckdb",
    raw_dir: Path | str = "data/raw",
    *,
    request_interval_seconds: float = 1.0,
    retry_failed_only: bool = False,
    force: bool = False,
    market_run_id: str = "DAM",
    ingest: Callable[..., int] = ingest_trade_date,
    sleeper: Callable[[float], None] = time.sleep,
) -> IngestionSummary:
    """Process every date in an inclusive, bounded range and record outcomes."""
    if request_interval_seconds < 0:
        raise ValueError("request interval cannot be negative")
    dates = _all_dates(start, end)
    con = connect(database_path)
    try:
        known = dict(con.execute("SELECT trade_date, status FROM ops.ingestion_metadata WHERE dataset='demand_forecast'").fetchall())
        failed = {row[0] for row in con.execute("SELECT trade_date FROM ops.failed_ingestions WHERE dataset='demand_forecast'").fetchall()}
    finally:
        con.close()
    if retry_failed_only:
        dates = [day for day in dates if day in failed]
    elif not force:
        dates = [day for day in dates if known.get(day) != "success"]

    run_id = str(uuid4())
    started = datetime.now(UTC)
    con = connect(database_path)
    con.execute("INSERT INTO ops.pipeline_runs(run_id,pipeline,started_at,status) VALUES (?, 'backfill', ?, 'running')", [run_id, started])
    con.close()
    successes: list[date] = []
    failures: list[date] = []
    records = 0
    for index, day in enumerate(dates):
        try:
            count = ingest(day, database_path, raw_dir, market_run_id)
            successes.append(day)
            records += count
        except Exception as exc:
            LOGGER.exception("Ingestion failed for trade date %s", day)
            failures.append(day)
            failed_at = datetime.now(UTC)
            con = connect(database_path)
            try:
                con.execute("BEGIN TRANSACTION")
                con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
                    VALUES ('demand_forecast', ?, 'failed', 0, NULL, ?)""", [day, str(exc)])
                con.execute("""INSERT INTO ops.failed_ingestions VALUES ('demand_forecast', ?, ?, ?, 1)
                    ON CONFLICT(dataset,trade_date) DO UPDATE SET failed_at=excluded.failed_at,
                    error=excluded.error, attempts=ops.failed_ingestions.attempts+1""", [day, failed_at, str(exc)])
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            finally:
                con.close()
        if index + 1 < len(dates) and request_interval_seconds:
            sleeper(request_interval_seconds)
    finished = datetime.now(UTC)
    duration = (finished - started).total_seconds()
    status = "success" if not failures else ("failed" if not successes else "partial")
    con = connect(database_path)
    try:
        con.execute("""UPDATE ops.pipeline_runs SET finished_at=?, successful_dates=?, failed_dates=?,
            records_processed=?, status=? WHERE run_id=?""",
            [finished, ",".join(map(str, successes)), ",".join(map(str, failures)), records, status, run_id])
    finally:
        con.close()
    return IngestionSummary(run_id, tuple(successes), tuple(failures), records, duration)


def run_incremental(
    end: date,
    lookback_days: int = 3,
    database_path: Path | str = "data/gridstream.duckdb",
    raw_dir: Path | str = "data/raw",
    **kwargs: object,
) -> IngestionSummary:
    """Fill missing/incomplete dates in a configurable trailing window."""
    if lookback_days < 1:
        raise ValueError("lookback_days must be at least one")
    start = end - timedelta(days=lookback_days - 1)
    return run_backfill(start, end, database_path, raw_dir, **kwargs)
