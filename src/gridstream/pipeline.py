"""Bounded historical and incremental ingestion orchestration."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from gridstream.caiso import ingest_trade_date
from gridstream.db import connect
from gridstream.sources import ingest_actual_demand, ingest_lmp

LOGGER = logging.getLogger(__name__)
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
    datasets: tuple[str, ...] = ("demand_forecast",),
    ingest: Callable[..., int] = ingest_trade_date,
    ingesters: dict[str, Callable[[date, Path | str, Path | str], int]] | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> IngestionSummary:
    """Process every date in an inclusive, bounded range and record outcomes."""
    if request_interval_seconds < 0:
        raise ValueError("request interval cannot be negative")
    dates = _all_dates(start, end)
    supported = {"demand_forecast", "actual_demand", "wholesale_prices"}
    if not datasets or set(datasets) - supported:
        raise ValueError(f"datasets must be selected from {sorted(supported)}")
    clients: dict[str, Callable[[date, Path | str, Path | str], int]] = {
        "demand_forecast": lambda day, db, raw: ingest_trade_date(day, db, raw, market_run_id),
        "actual_demand": ingest_actual_demand,
        "wholesale_prices": ingest_lmp,
    }
    if ingest is not ingest_trade_date:
        clients["demand_forecast"] = lambda day, db, raw: ingest(day, db, raw, market_run_id)
    if ingesters:
        clients.update(ingesters)
    con = connect(database_path)
    try:
        known = {(dataset, trade_date): status for dataset, trade_date, status in con.execute(
            "SELECT dataset, trade_date, status FROM ops.ingestion_metadata WHERE dataset IN (?, ?, ?)",
            ["demand_forecast", "actual_demand", "wholesale_prices"],
        ).fetchall()}
        failed = {(dataset, trade_date) for dataset, trade_date in con.execute(
            "SELECT dataset, trade_date FROM ops.failed_ingestions WHERE dataset IN (?, ?, ?)",
            ["demand_forecast", "actual_demand", "wholesale_prices"],
        ).fetchall()}
    finally:
        con.close()
    if retry_failed_only:
        dates = [day for day in dates if any((dataset, day) in failed for dataset in datasets)]
    elif not force:
        dates = [day for day in dates if any(known.get((dataset, day)) != "success" for dataset in datasets)]

    run_id = str(uuid4())
    started = datetime.now(UTC)
    con = connect(database_path)
    con.execute("INSERT INTO ops.pipeline_runs(run_id,pipeline,started_at,status) VALUES (?, 'backfill', ?, 'running')", [run_id, started])
    con.close()
    successes: list[date] = []
    failures: list[date] = []
    records = 0
    for index, day in enumerate(dates):
        day_failed = False
        for dataset in datasets:
            if not force and known.get((dataset, day)) == "success":
                continue
            if retry_failed_only and (dataset, day) not in failed:
                continue
            try:
                count = clients[dataset](day, database_path, raw_dir)
                records += count
            except Exception as exc:
                LOGGER.exception("Ingestion failed for %s on trade date %s", dataset, day)
                day_failed = True
                failed_at = datetime.now(UTC)
                con = connect(database_path)
                try:
                    con.execute("BEGIN TRANSACTION")
                    con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
                        VALUES (?, ?, 'failed', 0, NULL, ?)""", [dataset, day, str(exc)])
                    con.execute("""INSERT INTO ops.failed_ingestions VALUES (?, ?, ?, ?, 1)
                        ON CONFLICT(dataset,trade_date) DO UPDATE SET failed_at=excluded.failed_at,
                        error=excluded.error, attempts=ops.failed_ingestions.attempts+1""",
                        [dataset, day, failed_at, str(exc)])
                    con.execute("COMMIT")
                except Exception:
                    con.execute("ROLLBACK")
                    raise
                finally:
                    con.close()
            if (index + 1 < len(dates) or dataset != datasets[-1]) and request_interval_seconds:
                sleeper(request_interval_seconds)
        if day_failed:
            failures.append(day)
        else:
            successes.append(day)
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
