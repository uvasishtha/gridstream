"""Leakage-safe short-horizon CAISO demand forecasting and evaluation."""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb

from gridstream.db import connect

if TYPE_CHECKING:
    import numpy as np
    import pandas as pd
    from sklearn.ensemble import RandomForestRegressor

PACIFIC = "America/Los_Angeles"
FEATURES = (
    "hour_sin", "hour_cos", "weekday_sin", "weekday_cos", "year_day_sin", "year_day_cos",
    "lag_24_mw", "lag_168_mw", "mean_previous_24h_mw",
)
MODEL_NAME = "random_forest"
BASELINE_NAME = "seasonal_naive_168h"


@dataclass(frozen=True)
class ForecastSummary:
    run_id: str
    area: str
    evaluation_start: str
    evaluation_end: str
    forecast_start: str
    forecast_end: str
    metrics: dict[str, dict[str, float | int]]
    future_forecasts: int


def _actual_hourly_series(database_path: Path | str, area: str) -> pd.Series:
    import pandas as pd

    con = duckdb.connect(str(database_path), read_only=True)
    try:
        rows = con.execute(
            """SELECT date_trunc('hour', interval_start) AS interval_start,
                      avg(demand_mw) AS demand_mw
               FROM analytics.actual_demand WHERE area = ?
               GROUP BY 1 ORDER BY 1""",
            [area],
        ).fetchall()
    finally:
        con.close()
    if not rows:
        raise ValueError(f"No actual demand history found for area {area!r}")
    timestamps = pd.to_datetime([row[0] for row in rows], utc=True)
    values = pd.Series([float(row[1]) for row in rows], index=timestamps, name="demand_mw")
    values = values.groupby(level=0).mean().sort_index()
    full_index = pd.date_range(values.index.min(), values.index.max(), freq="h", tz="UTC")
    return values.reindex(full_index).asfreq("h")


def _calendar_features(index: pd.DatetimeIndex) -> pd.DataFrame:
    import numpy as np
    import pandas as pd

    local = index.tz_convert(PACIFIC)
    hour = local.hour.to_numpy()
    weekday = local.day_of_week.to_numpy()
    year_day = local.day_of_year.to_numpy()
    return pd.DataFrame(
        {
            "hour_sin": np.sin(2 * np.pi * hour / 24),
            "hour_cos": np.cos(2 * np.pi * hour / 24),
            "weekday_sin": np.sin(2 * np.pi * weekday / 7),
            "weekday_cos": np.cos(2 * np.pi * weekday / 7),
            "year_day_sin": np.sin(2 * np.pi * year_day / 365.25),
            "year_day_cos": np.cos(2 * np.pi * year_day / 365.25),
        },
        index=index,
    )


def build_features(demand_mw: pd.Series) -> tuple[pd.DataFrame, pd.Series]:
    """Build UTC-hour training rows using only observed values before each target."""
    import pandas as pd

    if not isinstance(demand_mw.index, pd.DatetimeIndex) or demand_mw.index.tz is None:
        raise ValueError("Demand history must use a timezone-aware DatetimeIndex")
    values = demand_mw.sort_index().astype(float)
    features = _calendar_features(values.index)
    features["lag_24_mw"] = values.shift(24)
    features["lag_168_mw"] = values.shift(168)
    features["mean_previous_24h_mw"] = values.shift(1).rolling(24, min_periods=24).mean()
    valid = features.notna().all(axis=1) & values.notna()
    return features.loc[valid, list(FEATURES)], values.loc[valid]


def _features_at(history: pd.Series, timestamp: pd.Timestamp) -> pd.DataFrame:
    import pandas as pd

    ts = timestamp.tz_convert("UTC")
    required = [ts - pd.Timedelta(hours=hours) for hours in range(1, 169)]
    previous = history.reindex(required)
    if previous.isna().any():
        raise ValueError(
            f"Cannot forecast {ts}: the preceding 168 hours contain gaps; ingest complete hourly demand first"
        )
    row = _calendar_features(pd.DatetimeIndex([ts]))
    row["lag_24_mw"] = [float(history.loc[ts - pd.Timedelta(hours=24)])]
    row["lag_168_mw"] = [float(history.loc[ts - pd.Timedelta(hours=168)])]
    row["mean_previous_24h_mw"] = [float(previous.iloc[:24].mean())]
    return row.loc[:, list(FEATURES)]


def _recursive_predictions(
    history: pd.Series,
    timestamps: pd.DatetimeIndex,
    model: RandomForestRegressor | None,
) -> list[float]:
    import pandas as pd

    evolving = history.copy()
    predictions: list[float] = []
    for timestamp in timestamps:
        timestamp = timestamp.tz_convert("UTC")
        if model is None:
            prior_week = timestamp - pd.Timedelta(hours=168)
            prediction = float(evolving.loc[prior_week])
        else:
            prediction = float(model.predict(_features_at(evolving, timestamp))[0])
        predictions.append(prediction)
        evolving.loc[timestamp] = prediction
    return predictions


def _metrics(actual: np.ndarray, predicted: np.ndarray) -> dict[str, float | int]:
    import numpy as np

    errors = predicted - actual
    return {
        "evaluated_intervals": len(actual),
        "mae_mw": float(np.mean(np.abs(errors))),
        "rmse_mw": float(np.sqrt(np.mean(np.square(errors)))),
        "wape_percent": float(100 * np.sum(np.abs(errors)) / np.sum(np.abs(actual))),
        "bias_mw": float(np.mean(errors)),
    }


def run_forecast(
    database_path: Path | str = "data/gridstream.duckdb",
    area: str = "CA ISO-TAC",
    evaluation_days: int = 7,
    forecast_hours: int = 24,
    minimum_training_rows: int = 24 * 14,
) -> ForecastSummary:
    """Evaluate two models on a recursive holdout, then persist their next-hour forecasts."""
    import numpy as np
    import pandas as pd
    import sklearn
    from sklearn.ensemble import RandomForestRegressor

    if evaluation_days < 1 or evaluation_days > 14:
        raise ValueError("evaluation_days must be between 1 and 14")
    if forecast_hours < 1 or forecast_hours > 168:
        raise ValueError("forecast_hours must be between 1 and 168")

    history = _actual_hourly_series(database_path, area)
    if len(history.dropna()) < 168 + minimum_training_rows + evaluation_days * 24:
        raise ValueError(
            "Insufficient actual demand history: need at least 14 training days after the 168-hour "
            "seasonal lag plus the requested evaluation window"
        )
    if history.isna().iloc[-168:].any():
        raise ValueError("The most recent 168 hours are incomplete; ingest a complete hourly history")

    latest = history.index[-1]
    evaluation_start = latest - pd.Timedelta(hours=evaluation_days * 24 - 1)
    training_end = evaluation_start - pd.Timedelta(hours=1)
    training_history = history.loc[:training_end]
    evaluation_index = history.index[history.index >= evaluation_start]
    if len(evaluation_index) != evaluation_days * 24:
        raise ValueError("Evaluation window is incomplete; provide continuous hourly actual demand")
    features, targets = build_features(training_history)
    if len(targets) < minimum_training_rows:
        raise ValueError(
            f"Only {len(targets)} usable training rows; at least {minimum_training_rows} are required"
        )

    model = RandomForestRegressor(
        n_estimators=200, min_samples_leaf=3, max_features=1.0, random_state=42, n_jobs=1,
    )
    model.fit(features, targets)
    evaluation_actual = history.reindex(evaluation_index).to_numpy(dtype=float)
    if not np.isfinite(evaluation_actual).all():
        raise ValueError("Evaluation actuals contain gaps or non-finite values")

    evaluation_predictions = {
        BASELINE_NAME: _recursive_predictions(training_history, evaluation_index, None),
        MODEL_NAME: _recursive_predictions(training_history, evaluation_index, model),
    }
    metrics = {
        name: _metrics(evaluation_actual, np.asarray(predictions))
        for name, predictions in evaluation_predictions.items()
    }

    all_features, all_targets = build_features(history)
    future_model = RandomForestRegressor(
        n_estimators=200, min_samples_leaf=3, max_features=1.0, random_state=42, n_jobs=1,
    )
    future_model.fit(all_features, all_targets)
    future_index = pd.date_range(latest + pd.Timedelta(hours=1), periods=forecast_hours, freq="h", tz="UTC")
    future_predictions = {
        BASELINE_NAME: _recursive_predictions(history, future_index, None),
        MODEL_NAME: _recursive_predictions(history, future_index, future_model),
    }

    run_id = str(uuid.uuid4())
    created_at = datetime.now(UTC)
    run_metadata = json.dumps(
        {
            "evaluation_days": evaluation_days,
            "forecast_hours": forecast_hours,
            "features": list(FEATURES),
            "training_windows": {
                "evaluation_start": history.index.min().isoformat(),
                "evaluation_end": training_end.isoformat(),
                "future_start": history.index.min().isoformat(),
                "future_end": latest.isoformat(),
            },
            "model": "sklearn.RandomForestRegressor",
            "sklearn_version": sklearn.__version__,
            "parameters": future_model.get_params(deep=False),
        },
        sort_keys=True,
    )
    forecast_rows: list[tuple[Any, ...]] = []
    for name, predictions in evaluation_predictions.items():
        forecast_rows.extend(
            (run_id, name, area, timestamp.to_pydatetime(), i + 1, "evaluation", float(prediction),
             float(actual))
            for i, (timestamp, prediction, actual) in enumerate(
                zip(evaluation_index, predictions, evaluation_actual, strict=True)
            )
        )
    for name, predictions in future_predictions.items():
        forecast_rows.extend(
            (run_id, name, area, timestamp.to_pydatetime(), i + 1, "future", float(prediction), None)
            for i, (timestamp, prediction) in enumerate(zip(future_index, predictions, strict=True))
        )

    con = connect(database_path)
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute(
            """INSERT INTO analytics.forecast_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [run_id, created_at, area, history.index.min().to_pydatetime(), training_end.to_pydatetime(),
             evaluation_start.to_pydatetime(), latest.to_pydatetime(), future_index[0].to_pydatetime(),
             future_index[-1].to_pydatetime(), ",".join(FEATURES), run_metadata],
        )
        con.executemany(
            "INSERT INTO analytics.forecast_metrics VALUES (?, ?, ?, ?, ?, ?, ?)",
            [(run_id, name, int(values["evaluated_intervals"]), float(values["mae_mw"]),
              float(values["rmse_mw"]), float(values["wape_percent"]), float(values["bias_mw"]))
             for name, values in metrics.items()],
        )
        con.executemany(
            "INSERT INTO analytics.model_forecasts VALUES (?, ?, ?, ?, ?, ?, ?, ?)", forecast_rows,
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()

    return ForecastSummary(
        run_id=run_id,
        area=area,
        evaluation_start=evaluation_start.isoformat(),
        evaluation_end=latest.isoformat(),
        forecast_start=future_index[0].isoformat(),
        forecast_end=future_index[-1].isoformat(),
        metrics=metrics,
        future_forecasts=forecast_hours,
    )


def summary_as_dict(summary: ForecastSummary) -> dict[str, Any]:
    """Return a JSON-friendly representation for CLI output."""
    return asdict(summary)
