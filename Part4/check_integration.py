"""Part 4: check that Parts 1, 2 and 3 plug into the live scorer (no Docker needed).

It replays Part 1's clean table through the same code path as the live scorer
(message -> LiveScorer -> make_features -> predict), then compares the result
with a plain batch run of make_features + predict on the full table.
Both paths must agree, which proves the live pipeline builds features exactly
like training did.

Run from the Part4 folder:
    python check_integration.py
"""

from __future__ import annotations

import time
from pathlib import Path

import pandas as pd

from producer import DEFAULT_PARQUET, TZ, load_slots, to_message
from scorer import PROJECT, LiveScorer, load_bundle, load_zone_clusters, make_features, predict


def main(start="2019-08-03", end="2019-08-12 06:00", check_from="2019-08-11"):
    bundle = load_bundle(PROJECT / "Part3/models/lgbm_quantile_bundle.joblib")
    clusters = load_zone_clusters(PROJECT / "Part2/zone_clusters.csv")
    slots = load_slots(Path(DEFAULT_PARQUET), start, end)
    print(f"Replaying {len(slots):,} readings from {start} to {end} through LiveScorer")

    scorer = LiveScorer(bundle, clusters)
    live, started = [], time.perf_counter()
    for _, slot in slots.groupby("timestamp", sort=True):
        new = {}
        for seq, (_, row) in enumerate(slot.iterrows()):
            msg = to_message(row, seq)
            ts = scorer.add(msg)
            if ts is not None:
                new.setdefault(msg["zone"], set()).add(ts)
        out = scorer.score(new)
        if not out.empty:
            live.append(out)
    elapsed = time.perf_counter() - started
    live = pd.concat(live, ignore_index=True)
    print(f"Live path: {len(live):,} forecast rows in {elapsed:.1f} s; stats {scorer.stats}")

    # Batch path, as Part 3's notebook does it.
    full = make_features(slots, clusters, include_targets=False)
    batch = predict(full[full.feature_complete], bundle)
    t0 = pd.Timestamp(check_from, tz=TZ)

    # 1) Features: the live scorer must build the same model inputs as training.
    #    Rolling stats over a 700-slot window vs the full history differ only by
    #    floating-point rounding (about 1e-15), so allow 1e-9.
    live_feats = []
    for zone, rows in scorer.history.items():
        f = make_features(pd.DataFrame(list(rows)), clusters, include_targets=False)
        live_feats.append(f[f.feature_complete & (f.timestamp >= t0)])
    live_feats = pd.concat(live_feats)
    numeric = [c for c in bundle["features"] if c != "zone"]
    fb = full.set_index(["zone", "timestamp"]).loc[live_feats.set_index(["zone", "timestamp"]).index, numeric]
    fl = live_feats.set_index(["zone", "timestamp"])[numeric]
    feat_diff = float((fb.astype(float) - fl.astype(float)).abs().to_numpy().max())
    print(f"Features: compared {len(fl):,} rows, max difference {feat_diff:.1e}")

    # 2) Forecasts: those rounding differences can, very rarely, land exactly on a
    #    LightGBM split point and move a forecast a little. Report how often.
    key = ["timestamp", "zone", "horizon"]
    both = live[live.timestamp >= t0].merge(batch[batch.timestamp >= t0], on=key, suffixes=("_live", "_batch"))
    diffs = pd.concat([(both[f"{q}_live"] - both[f"{q}_batch"]).abs() for q in ("p10", "p50", "p90")])
    worst, share = float(diffs.max()), float((diffs > 1e-6).mean() * 100)
    print(f"Forecasts: compared {len(both):,}, max difference {worst * 100:.2f} percentage points, "
          f"{share:.2f}% of values differ at all")
    print(f"First forecast at {live.timestamp.min()} (needs one week of history)")
    assert len(both) > 0, "no overlapping forecasts to compare"
    assert feat_diff < 1e-9, "live features differ from training features: check Part 1/2 inputs"
    assert worst < 0.02, "live forecasts differ by 2+ points: check model bundle and features"
    print("PASS: Parts 1, 2 and 3 work inside the live scorer")


if __name__ == "__main__":
    main()
