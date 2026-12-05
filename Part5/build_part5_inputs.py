"""Part 5, step 1: build the two inputs the recommender needs.

1. walk_minutes.csv   walking time between every pair of zones, from zone_locations.csv
2. arrival_profile.csv expected cars arriving per zone in an hour, by weekday/weekend and
                       hour of day, from Part 1's history BEFORE the test period (no leakage)

If zone_locations.csv still has empty lat/lon, the script prints the main streets of
each zone from Part 1's raw data so you can find them on Google Maps
(right-click a spot -> the first line is "lat, lon" -> click to copy).

Run from the Part5 folder:
    python build_part5_inputs.py
"""

from __future__ import annotations

import math
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parent
CLEAN = PROJECT / "Part1/data/clean/occupancy_15min.parquet"
RAW = PROJECT / "Part1/data/raw/parking_events.parquet"
TZ = "Australia/Melbourne"
TEST_START = pd.Timestamp("2019-08-11", tz=TZ)   # Part 3's test period starts here

WALK_M_PER_MIN = 80        # about 4.8 km/h
DETOUR = 1.3               # streets are not straight lines


def street_hints() -> None:
    """Print the most common street names per zone, to help find each zone on a map."""
    if not RAW.exists():
        print(f"(No raw file at {RAW}; ask Part 1 for it, or find zones by name on a map.)")
        return
    import pyarrow.parquet as pq
    cols = pq.read_schema(RAW).names
    street_cols = [c for c in cols if "street" in c.lower() and "id" not in c.lower()]
    zone_col = next((c for c in cols if c.lower() == "areaname"), None)
    if not zone_col or not street_cols:
        print("Raw data has no street columns; find zones by name on a map.")
        return
    raw = pd.read_parquet(RAW, columns=[zone_col, *street_cols])
    raw[zone_col] = raw[zone_col].str.strip()
    print("\nMain street segments per zone (search these in Google Maps):")
    for zone, g in raw.groupby(zone_col):
        top = g[street_cols].astype(str).agg(" | ".join, axis=1).value_counts().head(3)
        print(f"\n  {zone}")
        for text, n in top.items():
            print(f"     {text}   ({n:,} events)")


def walk_minutes(loc: pd.DataFrame) -> pd.DataFrame:
    def metres(a, b):
        r = 6_371_000
        p1, p2 = math.radians(a.lat), math.radians(b.lat)
        dp, dl = p2 - p1, math.radians(b.lon - a.lon)
        h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
        return 2 * r * math.asin(math.sqrt(h))

    rows = []
    for a in loc.itertuples():
        for b in loc.itertuples():
            rows.append({"from_zone": a.zone, "to_zone": b.zone,
                         "minutes": round(metres(a, b) * DETOUR / WALK_M_PER_MIN, 1)})
    return pd.DataFrame(rows)


def arrival_profile(clean: pd.DataFrame) -> pd.DataFrame:
    """Cars arriving per hour, estimated from increases in occupied bays.

    The clean table only has occupancy, so arrivals = sum of positive 15-minute
    increases in `occupied`. This undercounts a little (a car leaving and another
    arriving in the same slot cancel out), which we state in the report.
    """
    df = clean.sort_values(["zone", "timestamp"]).copy()
    df = df[df["timestamp"] < TEST_START]
    df["arrivals"] = df.groupby("zone")["occupied"].diff().clip(lower=0)
    df["hour"] = df["timestamp"].dt.hour
    df["day_type"] = (df["timestamp"].dt.dayofweek >= 5).map({False: "weekday", True: "weekend"})
    df["date"] = df["timestamp"].dt.date
    per_hour = df.groupby(["zone", "day_type", "date", "hour"], as_index=False)["arrivals"].sum()
    return (per_hour.groupby(["zone", "day_type", "hour"], as_index=False)["arrivals"].mean()
            .rename(columns={"arrivals": "expected_arrivals"}).round(2))


def main() -> None:
    clean = pd.read_parquet(CLEAN)
    clean["timestamp"] = pd.to_datetime(clean["timestamp"])
    if clean["timestamp"].dt.tz is None:
        clean["timestamp"] = clean["timestamp"].dt.tz_localize(TZ)
    clean["timestamp"] = clean["timestamp"].dt.tz_convert(TZ)

    profile = arrival_profile(clean)
    profile.to_csv(HERE / "arrival_profile.csv", index=False)
    print(f"Wrote arrival_profile.csv ({len(profile)} rows, history before {TEST_START.date()})")

    capacity = clean.groupby("zone", as_index=False)["capacity"].max()
    capacity.to_csv(HERE / "zone_capacity.csv", index=False)

    loc = pd.read_csv(HERE / "zone_locations.csv")
    missing_zones = sorted(set(clean["zone"]) - set(loc["zone"]))
    empty = loc[loc[["lat", "lon"]].isna().any(axis=1)]["zone"].tolist()
    if missing_zones or empty:
        print("\nzone_locations.csv is not finished.")
        if missing_zones:
            print("  Zones in the data but not in the file:", missing_zones)
        if empty:
            print("  Zones without lat/lon:", empty)
        street_hints()
        raise SystemExit("\nFill in lat and lon for every zone, then run this script again.")

    walk = walk_minutes(loc)
    walk.to_csv(HERE / "walk_minutes.csv", index=False)
    far = walk[walk.from_zone != walk.to_zone]["minutes"]
    print(f"Wrote walk_minutes.csv: {len(loc)} zones, walks between zones {far.min():.1f} to {far.max():.1f} min")
    if far.max() > 40:
        print("  Check zone_locations.csv: a walk over 40 min in the CBD usually means a typo in lat/lon.")


if __name__ == "__main__":
    main()
