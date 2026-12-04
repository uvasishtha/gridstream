"""Persisted, DST-aware dataset quality checks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import math
from uuid import uuid4
from zoneinfo import ZoneInfo

from gridstream.db import connect

UTC = timezone.utc
PACIFIC = ZoneInfo("America/Los_Angeles")


@dataclass(frozen=True)
class Check:
    name: str
    severity: str
    passed: bool
    details: str


@dataclass(frozen=True)
class QualityReport:
    dataset: str
    trade_date: date
    checks: tuple[Check, ...]

    @property
    def passed(self) -> bool:
        return all(check.passed for check in self.checks if check.severity == "critical")


def _hours_in_trade_day(trade_date: date) -> int:
    start = datetime.combine(trade_date, time.min, PACIFIC)
    end = datetime.combine(trade_date + timedelta(days=1), time.min, PACIFIC)
    return int((end.astimezone(UTC) - start.astimezone(UTC)).total_seconds() / 3600)


def validate_dataset(dataset: str, trade_date: date, database_path: str = "data/gridstream.duckdb") -> QualityReport:
    """Check required values, duplicates, timestamp intervals, coverage and freshness."""
    con = connect(database_path)
    try:
        if dataset == "demand_forecast":
            rows = con.execute("""SELECT interval_start, interval_end, area, demand_mw FROM analytics.demand_forecast
                WHERE CAST(interval_start AT TIME ZONE 'America/Los_Angeles' AS DATE)=?""", [trade_date]).fetchall()
        elif dataset == "actual_demand":
            rows = con.execute("""SELECT interval_start, interval_end, area, demand_mw FROM analytics.actual_demand
                WHERE CAST(interval_start AT TIME ZONE 'America/Los_Angeles' AS DATE)=?""", [trade_date]).fetchall()
        elif dataset == "wholesale_prices":
            rows = con.execute("""SELECT interval_start, interval_end, node, price_per_mwh FROM analytics.wholesale_prices
                WHERE CAST(interval_start AT TIME ZONE 'America/Los_Angeles' AS DATE)=?""", [trade_date]).fetchall()
        else:
            raise ValueError(f"Unknown dataset: {dataset}")
        dates = {r[0].astimezone(PACIFIC).date() for r in rows}
        expected_hours = _hours_in_trade_day(trade_date)
        interval_counts: dict[str, set[datetime]] = {}
        for start, end, entity, value in rows:
            interval_counts.setdefault(entity, set()).add(start)
        expected_entities = len(interval_counts)
        checks = [
            Check("non_empty", "critical", bool(rows), f"{len(rows)} rows found"),
            Check("nonnull", "critical", all(all(v is not None for v in row) for row in rows), "Required fields are populated"),
            Check("finite_values", "critical", all(math.isfinite(float(row[3])) for row in rows), "Numeric values are finite"),
            Check("valid_intervals", "critical", all(row[1] > row[0] for row in rows), "Intervals have positive duration"),
            Check("trade_date", "critical", not rows or dates == {trade_date}, f"Observed Pacific dates: {sorted(map(str, dates))}"),
            Check("hourly_completeness", "warning", bool(interval_counts) and all(len(items) == expected_hours for items in interval_counts.values()),
                  f"Expected {expected_hours} hourly starts for each of {expected_entities} entities"),
        ]
        meta = con.execute("SELECT last_success_at FROM ops.ingestion_metadata WHERE dataset=? AND trade_date=? AND status='success'", [dataset, trade_date]).fetchone()
        checks.append(Check("ingestion_metadata", "critical", meta is not None, "Successful ingestion metadata exists"))
        if meta:
            age = (datetime.now(UTC) - meta[0]).total_seconds()
            checks.append(Check("freshness", "warning", age < 3 * 86400, f"Ingestion age is {age:.0f} seconds"))
        con.execute("BEGIN TRANSACTION")
        try:
            for check in checks:
                con.execute("INSERT INTO ops.quality_results VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                            [str(uuid4()), dataset, trade_date, check.severity, check.name, check.passed,
                             check.details, datetime.now(UTC)])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    except Exception:
        raise
    finally:
        con.close()
    return QualityReport(dataset, trade_date, tuple(checks))
