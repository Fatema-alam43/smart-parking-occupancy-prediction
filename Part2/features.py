"""Leakage-safe feature construction shared by model training and live scoring.

Input rows must contain a zone, a timezone-aware timestamp, occupancy_rate,
temperature, rain, and is_holiday.  The function keeps one row for every
observed slot and adds ``feature_complete`` rather than silently removing rows.
This is important for the replay scorer: it can emit a forecast only after the
one-week lag history is available, while training can additionally require a
known future target.
"""

from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import pandas as pd

LAGS = {"lag_15m": 1, "lag_30m": 2, "lag_1h": 4, "lag_1d": 96, "lag_1w": 672}
ROLLING_WINDOWS = {"rolling_mean_1h": 4, "rolling_std_1h": 4,
                   "rolling_mean_3h": 12, "rolling_std_3h": 12}
TARGETS = {"target_1h": 4, "target_2h": 8, "target_3h": 12}
MODEL_FEATURES = [
    "occupancy_rate_current", *LAGS.keys(), *ROLLING_WINDOWS.keys(),
    "hour", "day_of_week", "is_weekend", "is_holiday", "temperature", "rain",
    "zone", "zone_cluster",
]


def load_zone_clusters(path: str) -> dict[str, int]:
    """Load the stable zone-to-cluster mapping produced by ``build_part2.py``."""
    frame = pd.read_csv(path)
    required = {"zone", "cluster"}
    if not required.issubset(frame.columns):
        raise ValueError(f"Cluster file must contain {sorted(required)}")
    return dict(zip(frame["zone"].astype(str), frame["cluster"].astype(int)))


def _validate_input(frame: pd.DataFrame) -> None:
    required = {"timestamp", "zone", "occupancy_rate", "temperature", "rain", "is_holiday"}
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")
    if frame[["timestamp", "zone"]].duplicated().any():
        raise ValueError("Input has duplicate (timestamp, zone) keys")
    if not frame["occupancy_rate"].between(0, 1).all():
        raise ValueError("occupancy_rate must be within [0, 1]")


def make_features(
    df: pd.DataFrame,
    zone_clusters: Mapping[str, int] | None = None,
    include_targets: bool = True,
) -> pd.DataFrame:
    """Create causal features and optional 1, 2, and 3 hour occupancy targets.

    Every lag and rolling window is calculated per zone after a one-row shift,
    so features at time *t* only use readings at times strictly before *t*.
    Targets are forward shifts and are never included in ``MODEL_FEATURES``.
    """
    _validate_input(df)
    out = df.copy()
    out["timestamp"] = pd.to_datetime(out["timestamp"])
    if out["timestamp"].dt.tz is None:
        raise ValueError("timestamp must be timezone-aware Melbourne local time")
    out = out.sort_values(["zone", "timestamp"], kind="stable").reset_index(drop=True)
    out["zone"] = out["zone"].astype(str)
    out["occupancy_rate_current"] = out["occupancy_rate"].astype(float)

    grouped = out.groupby("zone", sort=False)["occupancy_rate_current"]
    for name, slots in LAGS.items():
        out[name] = grouped.shift(slots)

    # Shift first: a rolling statistic cannot include the current reading.
    previous = grouped.shift(1)
    out["rolling_mean_1h"] = previous.groupby(out["zone"], sort=False).transform(
        lambda s: s.rolling(4, min_periods=4).mean()
    )
    out["rolling_std_1h"] = previous.groupby(out["zone"], sort=False).transform(
        lambda s: s.rolling(4, min_periods=4).std(ddof=0)
    )
    out["rolling_mean_3h"] = previous.groupby(out["zone"], sort=False).transform(
        lambda s: s.rolling(12, min_periods=12).mean()
    )
    out["rolling_std_3h"] = previous.groupby(out["zone"], sort=False).transform(
        lambda s: s.rolling(12, min_periods=12).std(ddof=0)
    )

    out["hour"] = out["timestamp"].dt.hour
    out["day_of_week"] = out["timestamp"].dt.dayofweek
    out["is_weekend"] = (out["day_of_week"] >= 5).astype("int8")
    out["is_holiday"] = out["is_holiday"].astype("int8")
    out["zone_cluster"] = out["zone"].map(zone_clusters or {}).fillna(-1).astype("int8")
    if (out["zone_cluster"] < 0).any() and zone_clusters is not None:
        unknown = sorted(out.loc[out["zone_cluster"] < 0, "zone"].unique())
        raise ValueError(f"Zones missing from cluster map: {unknown}")

    feature_value_columns = [
        "occupancy_rate_current", *LAGS.keys(), *ROLLING_WINDOWS.keys(),
        "temperature", "rain", "zone_cluster",
    ]
    out["feature_complete"] = out[feature_value_columns].notna().all(axis=1)
    if include_targets:
        for name, slots in TARGETS.items():
            out[name] = grouped.shift(-slots)
        out["target_complete"] = out[list(TARGETS)].notna().all(axis=1)
        out["training_ready"] = out["feature_complete"] & out["target_complete"]
    return out
