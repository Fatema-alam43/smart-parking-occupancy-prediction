"""Part 5, step 5: worked example for one weekday morning peak (for the report).

Uses the real Part 1 data, Part 2 features and Part 3 model (no Docker needed).
By default it picks the busiest weekday slot between 7:00 and 10:00 in the test
period (Aug 11 to 31); or pass a time:  python peak_example.py --when "2019-08-13 08:00"

Saves peak_example_zones.csv, peak_example_plan.csv and peak_example.md.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parent
sys.path.insert(0, str(PROJECT / "Part2"))
sys.path.insert(0, str(PROJECT / "Part3"))
from features import load_zone_clusters, make_features  # noqa: E402
from predict import load_bundle, predict  # noqa: E402

import recommend as rec  # noqa: E402

TZ = "Australia/Melbourne"


def _table(df: pd.DataFrame) -> str:
    try:
        return df.to_markdown(index=False)      # needs the "tabulate" package
    except ImportError:
        return "```\n" + df.to_string(index=False) + "\n```"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--when", help='forecast time, e.g. "2019-08-13 08:00" (Melbourne time)')
    args = ap.parse_args()

    clean = pd.read_parquet(PROJECT / "Part1/data/clean/occupancy_15min.parquet")
    clean["timestamp"] = pd.to_datetime(clean["timestamp"])
    if clean["timestamp"].dt.tz is None:
        clean["timestamp"] = clean["timestamp"].dt.tz_localize(TZ)
    clean["timestamp"] = clean["timestamp"].dt.tz_convert(TZ)
    feats = make_features(clean, load_zone_clusters(PROJECT / "Part2/zone_clusters.csv"), include_targets=False)
    test = feats[feats.feature_complete & (feats.timestamp >= pd.Timestamp("2019-08-11", tz=TZ))]

    if args.when:
        when = pd.Timestamp(args.when, tz=TZ)
    else:
        peak = test[(test.timestamp.dt.dayofweek < 5) & test.timestamp.dt.hour.between(7, 9)]
        when = peak.groupby("timestamp")["occupancy_rate"].mean().idxmax()
    rows = test[test.timestamp == when]
    if rows.empty:
        raise SystemExit(f"No feature-complete rows at {when}")

    forecasts = predict(rows, load_bundle(PROJECT / "Part3/models/lgbm_quantile_bundle.joblib"))
    current = dict(zip(rows.zone, rows.occupancy_rate))
    per_zone, plan, summary = rec.recommend(forecasts, current, rec.load_inputs(HERE))

    show = per_zone[["zone", "capacity", "now", "p50_1h", "p90_1h", "free_safe", "demand",
                     "lp_stay", "lp_redirected", "lp_received", "alert"]].copy()
    for c in ("now", "p50_1h", "p90_1h"):
        show[c] = (show[c] * 100).round(0).astype(int).astype(str) + "%"
    pd.set_option("display.width", 200, "display.max_colwidth", 90)
    print(f"\nForecast time: {when:%A %d %B %Y, %H:%M} (Melbourne)\n")
    print(show.to_string(index=False))
    print("\nLP plan (drivers sent to another zone):")
    moved = plan[plan.from_zone != plan.to_zone]
    print(moved.to_string(index=False) if len(moved) else "  nobody needs to move")
    print("\nSummary:", summary)

    per_zone.to_csv(HERE / "peak_example_zones.csv", index=False)
    plan.to_csv(HERE / "peak_example_plan.csv", index=False)
    alerts = [a for a in per_zone.alert if a]
    md = [f"# Worked example: {when:%A %d %B %Y, %H:%M}", "",
          "## Alerts (rule-based)", *([f"- {a}" for a in alerts] or ["- No zone is forecast to pass 90% within the hour."]),
          "", "## LP result", f"- Solver status: {summary['status']}",
          f"- Drivers expected next hour: {summary['drivers_expected']}",
          f"- Safe free bays (from P90): {summary['free_safe_total']}",
          f"- Drivers redirected: {summary['redirected']}, total extra walking: {summary['total_walk_min']} min",
          f"- Drivers who could not be placed: {summary['unplaced']}", "",
          "## Per zone", show.to_markdown(index=False) if hasattr(show, "to_markdown") else show.to_string(index=False)]
    (HERE / "peak_example.md").write_text("\n".join(md), encoding="utf-8")
    print("\nSaved peak_example_zones.csv, peak_example_plan.csv and peak_example.md")


if __name__ == "__main__":
    main()
