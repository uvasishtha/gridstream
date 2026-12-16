"""Explainable historical demand and price outlier detection."""

from __future__ import annotations

import statistics
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from gridstream.db import connect

PACIFIC = ZoneInfo("America/Los_Angeles")
DEFAULT_LOOKBACK_DAYS = 56
DEFAULT_MIN_HISTORY = 4
ROBUST_Z_THRESHOLD = 3.5


@dataclass(frozen=True)
class AnomalySummary:
    dataset: str
    observations: int
    evaluated: int
    anomalies: int
    lookback_days: int
    minimum_history: int


def _observations(database_path: Path | str, dataset: str) -> list[tuple[datetime, str, str, float]]:
    con = duckdb.connect(str(database_path), read_only=True)
    try:
        if dataset == "actual_demand":
            rows = con.execute(
                """SELECT date_trunc('hour', interval_start), area, 'demand_mw', avg(demand_mw)
                   FROM analytics.actual_demand GROUP BY 1, 2 ORDER BY 1, 2"""
            ).fetchall()
        elif dataset == "wholesale_prices":
            rows = con.execute(
                """SELECT date_trunc('hour', interval_start), node || '|' || price_type,
                          'price_per_mwh', avg(price_per_mwh)
                   FROM analytics.wholesale_prices GROUP BY 1, 2, 3 ORDER BY 1, 2"""
            ).fetchall()
        else:
            raise ValueError("dataset must be actual_demand or wholesale_prices")
    finally:
        con.close()
    return [(timestamp, entity, metric, float(value)) for timestamp, entity, metric, value in rows]


def detect_anomalies(
    database_path: Path | str = "data/gridstream.duckdb",
    dataset: str = "wholesale_prices",
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    minimum_history: int = DEFAULT_MIN_HISTORY,
) -> AnomalySummary:
    """Compare each value with prior observations for its Pacific weekday/hour bucket.

    The median and MAD use only earlier observations from the same entity and local hour
    of week. A dispersion floor prevents constant historical prices or loads from
    producing infinite scores; the floor is 25% of median price (at least $50/MWh) or
    5% of median demand (at least 50 MW).
    """
    if lookback_days < 28 or lookback_days > 365:
        raise ValueError("lookback_days must be between 28 and 365")
    if minimum_history < 3 or minimum_history > 52:
        raise ValueError("minimum_history must be between 3 and 52")
    observations = _observations(database_path, dataset)
    if not observations:
        raise ValueError(f"No observations found for {dataset}; ingest source data first")

    seasonal_history: dict[tuple[str, int], deque[tuple[datetime, float]]] = defaultdict(deque)
    flagged: list[tuple[object, ...]] = []
    evaluated = 0
    detected_at = datetime.now(UTC)
    floor_base = 50.0
    for timestamp, entity, metric, value in observations:
        if timestamp.tzinfo is None:
            raise ValueError("Source intervals must be timezone-aware")
        local = timestamp.astimezone(PACIFIC)
        bucket = local.weekday() * 24 + local.hour
        prior = seasonal_history[(entity, bucket)]
        cutoff = timestamp - timedelta(days=lookback_days)
        while prior and prior[0][0] < cutoff:
            prior.popleft()

        if len(prior) >= minimum_history:
            historical = [previous_value for _, previous_value in prior]
            median = statistics.median(historical)
            mad = statistics.median(abs(previous_value - median) for previous_value in historical)
            scale = 1.4826 * mad
            if dataset == "wholesale_prices":
                minimum_deviation = max(floor_base, abs(median) * 0.25)
            else:
                minimum_deviation = max(floor_base, abs(median) * 0.05)
            scale = max(scale, minimum_deviation / ROBUST_Z_THRESHOLD)
            deviation = value - median
            score = abs(deviation) / scale
            evaluated += 1
            if score >= ROBUST_Z_THRESHOLD:
                direction = "high" if deviation > 0 else "low"
                explanation = (
                    f"{direction.title()} outlier versus {len(historical)} prior values at the same "
                    f"Pacific weekday/hour; median={median:.3f}, robust_z={score:.2f}, "
                    f"lookback={lookback_days} days"
                )
                flagged.append(
                    (dataset, timestamp, entity, metric, value, median, score, direction,
                     explanation, detected_at)
                )
        prior.append((timestamp, value))

    con = connect(database_path)
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute("DELETE FROM analytics.market_anomalies WHERE dataset = ?", [dataset])
        if flagged:
            con.executemany(
                """INSERT INTO analytics.market_anomalies
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                flagged,
            )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    return AnomalySummary(
        dataset=dataset,
        observations=len(observations),
        evaluated=evaluated,
        anomalies=len(flagged),
        lookback_days=lookback_days,
        minimum_history=minimum_history,
    )


def detect_all_anomalies(
    database_path: Path | str = "data/gridstream.duckdb",
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    minimum_history: int = DEFAULT_MIN_HISTORY,
) -> list[AnomalySummary]:
    """Refresh demand and price outlier tables independently."""
    summaries = []
    for dataset in ("actual_demand", "wholesale_prices"):
        try:
            summaries.append(detect_anomalies(
                database_path, dataset, lookback_days, minimum_history
            ))
        except ValueError as error:
            if not str(error).startswith("No observations found"):
                raise
            summaries.append(
                AnomalySummary(dataset, observations=0, evaluated=0, anomalies=0,
                               lookback_days=lookback_days,
                               minimum_history=minimum_history)
            )
    return summaries
