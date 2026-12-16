"""Persisted, DST-aware dataset quality checks."""

from __future__ import annotations

import csv
import io
import math
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from uuid import uuid4
from zipfile import BadZipFile, ZipFile
from zoneinfo import ZoneInfo

from gridstream.caiso import request_window
from gridstream.db import connect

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
            rows = con.execute("""SELECT interval_start, interval_end, area, demand_mw, market_run_id FROM analytics.demand_forecast
                WHERE CAST(interval_start AT TIME ZONE 'America/Los_Angeles' AS DATE)=?""", [trade_date]).fetchall()
        elif dataset == "actual_demand":
            rows = con.execute("""SELECT interval_start, interval_end, area, demand_mw, area FROM analytics.actual_demand
                WHERE CAST(interval_start AT TIME ZONE 'America/Los_Angeles' AS DATE)=?""", [trade_date]).fetchall()
        elif dataset == "wholesale_prices":
            rows = con.execute("""SELECT interval_start, interval_end, node, price_per_mwh, market_run_id, price_type FROM analytics.wholesale_prices
                WHERE CAST(interval_start AT TIME ZONE 'America/Los_Angeles' AS DATE)=?""", [trade_date]).fetchall()
        else:
            raise ValueError(f"Unknown dataset: {dataset}")
        dates = {r[0].astimezone(PACIFIC).date() for r in rows}
        expected_hours = _hours_in_trade_day(trade_date)
        interval_counts: dict[str, set[datetime]] = {}
        for start, end, entity, value in rows:
            interval_counts.setdefault(entity, set()).add(start)
        expected_entities = len(interval_counts)
        day_start, day_end = request_window(trade_date)
        expected_starts = {day_start + timedelta(hours=n) for n in range(expected_hours)}
        complete = bool(interval_counts) and all(items == expected_starts for items in interval_counts.values())
        source_fragment = "SLD_FCST ACTUAL" if dataset == "actual_demand" else (
            "PRC_LMP" if dataset == "wholesale_prices" else "SLD_FCST"
        )
        raw_payloads = con.execute(
            """SELECT response_bytes FROM raw.caiso_responses
            WHERE source LIKE ? AND requested_start < ? AND requested_end > ?""",
            [f"%{source_fragment}%", day_end, day_start],
        ).fetchall()
        allowed_columns = {
            "INTERVALSTARTTIME_GMT", "INTERVALENDTIME_GMT", "INTERVAL_START_GMT",
            "INTERVAL_END_GMT", "INTERVALSTARTTIME", "INTERVALENDTIME", "TAC_AREA_NAME",
            "AREA", "REGION", "MW", "VALUE", "OPERATIONAL_FCST", "DEMAND_MW",
            "MARKET_RUN_ID", "OPR_DT", "OPR_HR", "OPR_INTERVAL", "NODE", "PNODE_ID",
            "NODE_ID", "LMP_PRC", "LMP_TYPE", "XML_DATA_ITEM", "LMP_ENE_PRC",
            "LMP_CONG_PRC", "LMP_LOSS_PRC", "OPR_DATE", "OPR_HOUR", "OPR_MINUTE",
        }
        unexpected: set[str] = set()
        for (payload,) in raw_payloads:
            try:
                with ZipFile(io.BytesIO(payload)) as archive:
                    members = [name for name in archive.namelist() if name.lower().endswith(".csv")]
                    if members:
                        header = next(csv.reader(io.StringIO(archive.read(members[0]).decode("utf-8-sig"))))
                        unexpected.update(name.strip().upper() for name in header if name.strip().upper() not in allowed_columns)
            except (BadZipFile, UnicodeDecodeError, StopIteration):
                unexpected.add("<unreadable raw schema>")
        schema_ok = bool(raw_payloads) and not unexpected
        key_indexes = {"demand_forecast": (0, 2, 4), "actual_demand": (0, 2),
                       "wholesale_prices": (0, 2, 4, 5)}[dataset]
        unique_keys = {tuple(row[i] for i in key_indexes) for row in rows}
        checks = [
            Check("non_empty", "critical", bool(rows), f"{len(rows)} rows found"),
            Check("duplicates", "critical", len(unique_keys) == len(rows),
                  f"{len(rows) - len(unique_keys)} duplicate primary-key rows"),
            Check("nonnull", "critical", all(all(v is not None for v in row) for row in rows), "Required fields are populated"),
            Check("finite_values", "critical", all(math.isfinite(float(row[3])) for row in rows), "Numeric values are finite"),
            Check("valid_intervals", "critical", all(row[1] > row[0] for row in rows), "Intervals have positive duration"),
            Check("trade_date", "critical", not rows or dates == {trade_date}, f"Observed Pacific dates: {sorted(map(str, dates))}"),
            Check("missing_intervals", "warning", complete,
                  f"Expected all {expected_hours} hourly UTC starts for each of {expected_entities} entities"),
            Check("schema_evolution", "warning", schema_ok,
                  f"Unexpected columns: {sorted(unexpected)}" if unexpected else
                  ("Source archive schema recognized" if raw_payloads else "No matching raw source archive found")),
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
    finally:
        con.close()
    return QualityReport(dataset, trade_date, tuple(checks))
