"""Part 3 -> Part 4 handoff: load the saved LightGBM quantile models and forecast.

Usage in the live scorer (Part 4):

    from predict import load_bundle, predict
    bundle = load_bundle("Part3/models/lgbm_quantile_bundle.joblib")
    feats = make_features(buffer_df, zone_clusters, include_targets=False)
    latest = feats[feats.feature_complete].groupby("zone").tail(1)
    forecasts = predict(latest, bundle)

`forecasts` has one row per zone x horizon with columns:
    timestamp (when the forecast was made), target_time (time it is about),
    zone, horizon ("1h", "2h", "3h"), p10, p50, p90   (occupancy rate, 0-1)
"""

from __future__ import annotations

import joblib
import numpy as np
import pandas as pd


def load_bundle(path: str) -> dict:
    """Load the dict saved by the Part 3 notebook (models + settings)."""
    return joblib.load(path)


def predict(features: pd.DataFrame, bundle: dict) -> pd.DataFrame:
    """Return calibrated P10/P50/P90 forecasts for every row and horizon."""
    X = features[bundle["features"]].copy()
    # LightGBM remembers categories by position, so the zone list must match training exactly.
    X["zone"] = pd.Categorical(X["zone"].astype(str), categories=bundle["zones"])
    if X["zone"].isna().any():
        raise ValueError("Unknown zone(s) not seen in training")

    ts = features["timestamp"].reset_index(drop=True)   # keeps the Melbourne time zone
    zones = features["zone"].astype(str).reset_index(drop=True)
    out = []
    for horizon, hours in bundle["horizons"].items():
        models = bundle["models"][horizon]
        q = np.column_stack([models[a].predict(X) for a in (0.1, 0.5, 0.9)])
        q = np.sort(q, axis=1)                      # fix any quantile crossing
        widen = bundle["band_adjust"][horizon]      # calibration from validation
        q[:, 0] -= widen
        q[:, 2] += widen
        q = np.clip(q, 0.0, 1.0)                    # occupancy rate lives in [0, 1]
        out.append(pd.DataFrame({
            "timestamp": ts,
            "target_time": ts + pd.Timedelta(hours=hours),
            "zone": zones,
            "horizon": horizon,
            "p10": q[:, 0], "p50": q[:, 1], "p90": q[:, 2],
        }))
    return pd.concat(out, ignore_index=True)
