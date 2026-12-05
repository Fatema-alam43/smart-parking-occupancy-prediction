"""Rebuild the Melbourne smart parking data handoff from the city CSV or ZIP."""

import argparse
import json
import math
import shutil
import statistics
import tempfile
from pathlib import Path
from time import perf_counter
from urllib.request import urlretrieve
from zipfile import ZipFile

import duckdb
import holidays
import pandas as pd
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq

PARKING_URL = "https://opendatasoft-s3.s3.amazonaws.com/downloads/archive/7pgd-bdf2.zip"
WEATHER_URL = (
    "https://archive-api.open-meteo.com/v1/archive?latitude=-37.8136&longitude=144.9631"
    "&start_date=2019-01-01&end_date=2019-12-31&hourly=temperature_2m,rain"
    "&timezone=GMT&models=era5"
)
TZ = "Australia/Melbourne"
START = "2019-06-01"
END = "2019-09-01"
ZONE_COUNT = 15


def download(url, path):
    if not path.exists():
        print(f"Downloading {path.name}", flush=True)
        partial = path.with_suffix(".download")
        urlretrieve(url, partial)
        partial.replace(path)
    return path


def extract_csv(path, scratch):
    if path.suffix.lower() == ".csv":
        return path
    with ZipFile(path) as archive:
        members = [name for name in archive.namelist() if name.lower().endswith(".csv") and not name.startswith("__MACOSX/")]
        if len(members) != 1:
            raise ValueError("Expected exactly one CSV in the parking archive")
        extracted = scratch / "source.csv"
        with archive.open(members[0]) as source, extracted.open("wb") as target:
            shutil.copyfileobj(source, target, 8 * 1024 * 1024)
        return extracted


def clean_events(db, source):
    print("Scanning the source CSV and staging June–August and May 31 arrivals", flush=True)
    db.execute("""
        CREATE TABLE source_slice AS
        SELECT * FROM read_csv(?, all_varchar=true, delim=',', quote='"', escape='"',
                               header=true, nullstr='', allow_quoted_nulls=false)
        WHERE substr(ArrivalTime, 1, 3) IN ('06/', '07/', '08/')
           OR starts_with(ArrivalTime, '05/31/')
    """, [str(source)])
    db.execute("""
        CREATE VIEW parsed AS
        SELECT trim(BayId) AS bay, trim(AreaName) AS zone,
               try_strptime(ArrivalTime, '%m/%d/%Y %I:%M:%S %p') AS arrival,
               try_strptime(DepartureTime, '%m/%d/%Y %I:%M:%S %p') AS departure,
               try_cast(VehiclePresent AS BOOLEAN) AS present
        FROM source_slice
    """)
    db.execute("""
        CREATE TABLE events AS
        SELECT DISTINCT * FROM parsed
        WHERE nullif(bay, '') IS NOT NULL AND nullif(zone, '') IS NOT NULL
          AND present IS NOT NULL
          AND departure > arrival AND departure <= arrival + INTERVAL 24 HOURS
          AND departure > ?::TIMESTAMP AND arrival < ?::TIMESTAMP
    """, [START, END])


def occupancy(db, zone_names):
    # First convert occupied stays to slot-index ranges. Merging those ranges
    # per bay keeps overlapping or repeated intervals from inflating counts.
    return db.execute("""
        WITH intervals AS (
            SELECT bay, zone,
                   TIMESTAMP '2019-06-01' + ceil(date_diff('second', TIMESTAMP '2019-06-01',
                       greatest(arrival, TIMESTAMP '2019-06-01')) / 900.0)::BIGINT
                       * INTERVAL 15 MINUTE AS first_slot,
                   TIMESTAMP '2019-06-01' + ceil(date_diff('second', TIMESTAMP '2019-06-01',
                       least(departure, TIMESTAMP '2019-09-01')) / 900.0)::BIGINT
                       * INTERVAL 15 MINUTE AS end_slot
            FROM events WHERE present AND zone IN (SELECT unnest(?))
        ), running AS (
            SELECT *, max(end_slot) OVER (
                PARTITION BY zone, bay ORDER BY first_slot, end_slot
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ) AS prior_end
            FROM intervals WHERE first_slot < end_slot
        ), islands AS (
            SELECT *, sum(CASE WHEN prior_end IS NULL OR first_slot > prior_end
                               THEN 1 ELSE 0 END) OVER (
                PARTITION BY zone, bay ORDER BY first_slot, end_slot
                ROWS UNBOUNDED PRECEDING
            ) AS island
            FROM running
        ), merged AS (
            SELECT zone, bay, min(first_slot) AS starts, max(end_slot) AS ends
            FROM islands GROUP BY zone, bay, island
        ), changes AS (
            SELECT zone, slot, sum(delta) AS delta
            FROM (
                SELECT zone, starts AS slot, 1 AS delta FROM merged
                UNION ALL SELECT zone, ends, -1 FROM merged
            ) GROUP BY zone, slot
        ), capacities AS (
            SELECT zone, count(DISTINCT bay)::INTEGER AS capacity
            FROM events WHERE zone IN (SELECT unnest(?)) GROUP BY zone
        )
        SELECT slot AS timestamp, zone,
               sum(coalesce(delta, 0)) OVER (PARTITION BY zone ORDER BY slot)::INTEGER AS occupied,
               capacity
        FROM capacities
        CROSS JOIN range(TIMESTAMP '2019-06-01', TIMESTAMP '2019-09-01',
                         INTERVAL 15 MINUTE) AS slots(slot)
        LEFT JOIN changes USING (zone, slot)
        ORDER BY slot, zone
    """, [zone_names, zone_names]).fetchdf()


def join_weather_and_holidays(frame, path):
    hour = json.loads(path.read_text())["hourly"]
    frame["timestamp"] = frame["timestamp"].dt.tz_localize(TZ)
    weather = pd.DataFrame({
        "hour_utc": pd.to_datetime(hour["time"], utc=True),
        "temperature": hour["temperature_2m"],
        "rain": hour["rain"],
    })
    frame["hour_utc"] = frame["timestamp"].dt.tz_convert("UTC").dt.floor("h")
    frame = frame.merge(weather, on="hour_utc", how="left", validate="many_to_one")
    frame["occupancy_rate"] = frame["occupied"] / frame["capacity"]
    victoria = holidays.country_holidays("AU", subdiv="VIC", years=2019)
    frame["is_holiday"] = frame["timestamp"].dt.date.isin(victoria)
    return frame[["timestamp", "zone", "occupied", "capacity", "occupancy_rate",
                  "temperature", "rain", "is_holiday"]]


def validate(frame, zones):
    timestamps = pd.date_range(START, END, freq="15min", inclusive="left", tz=TZ)
    missing = {
        zone: len(timestamps.difference(frame.loc[frame["zone"] == zone, "timestamp"]))
        for zone in zones
    }
    quality = {
        "rows": len(frame),
        "start": frame["timestamp"].min().isoformat(),
        "end": frame["timestamp"].max().isoformat(),
        "slots_per_zone": len(timestamps),
        "missing_slots_per_zone": missing,
        "out_of_range_rates": int((~frame["occupancy_rate"].between(0, 1)).sum()),
        "duplicate_keys": int(frame.duplicated(["timestamp", "zone"]).sum()),
        "missing_weather_rows": int(frame[["temperature", "rain"]].isna().any(axis=1).sum()),
        "holiday_dates": sorted({day.isoformat() for day in
                                 frame.loc[frame["is_holiday"], "timestamp"].dt.date}),
    }
    print(json.dumps(quality, indent=2), flush=True)
    if (any(missing.values()) or quality["out_of_range_rates"]
            or quality["duplicate_keys"] or quality["missing_weather_rows"]
            or len(frame) != len(timestamps) * len(zones)):
        raise ValueError("Occupancy panel failed validation")
    return quality


def benchmark(db, raw, scratch):
    print("Benchmarking CSV and Parquet at 10%, 50%, and 100%", flush=True)
    parquet = pq.ParquetFile(raw)
    schema = parquet.schema_arrow
    total = parquet.metadata.num_rows
    results = []
    for percent in (10, 50, 100):
        rows = math.floor(total * percent / 100)
        csv_path = scratch / "benchmark.csv"
        parquet_path = scratch / "benchmark.parquet"
        if percent == 100:
            parquet_path = raw
        else:
            db.execute("""
                COPY (SELECT * FROM read_parquet(?) LIMIT ?)
                TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
            """, [str(raw), rows, str(parquet_path)])
        db.execute("""
            COPY (SELECT * FROM read_parquet(?)) TO ? (FORMAT CSV, HEADER, NULL '')
        """, [str(parquet_path), str(csv_path)])
        readers = {
            "csv": lambda: csv.read_csv(csv_path, convert_options=csv.ConvertOptions(
                column_types=schema, strings_can_be_null=True, quoted_strings_can_be_null=False,
                null_values=[""])),
            "parquet": lambda: pq.read_table(parquet_path),
        }
        # Warm up each format, then alternate formats across three timed reads.
        for read in readers.values():
            assert read().num_rows == rows
        times = {name: [] for name in readers}
        for trial in range(3):
            for name in (readers if trial % 2 == 0 else reversed(readers)):
                started = perf_counter()
                loaded = readers[name]()
                times[name].append(perf_counter() - started)
                assert loaded.num_rows == rows
                del loaded
        results.append({
            "percent": percent, "rows": rows, "csv_bytes": csv_path.stat().st_size,
            "parquet_bytes": parquet_path.stat().st_size,
            "csv_seconds": round(statistics.median(times["csv"]), 4),
            "parquet_seconds": round(statistics.median(times["parquet"]), 4),
        })
    return results


def build(args, scratch):
    source = extract_csv(args.csv, scratch)
    db = duckdb.connect(str(scratch / "work.duckdb"))
    db.execute("SET threads TO 4")
    db.execute("SET memory_limit TO '2GB'")
    clean_events(db, source)
    # Inner-city area names are supplied in the allowlist beside the script.
    candidates = Path(__file__).with_name("cbd_areas.txt").read_text().splitlines()
    ranking = db.execute("""
        SELECT zone, count(*) FILTER (WHERE present AND arrival >= ?::TIMESTAMP)
                    AS occupied_events, count(DISTINCT bay) AS capacity
        FROM events WHERE zone IN (SELECT unnest(?)) GROUP BY zone
        HAVING occupied_events > 0 ORDER BY occupied_events DESC, zone LIMIT ?
    """, [START, candidates, ZONE_COUNT]).fetchdf()
    print(ranking.to_string(index=False), flush=True)
    zones = ranking["zone"].tolist()
    if len(zones) != ZONE_COUNT:
        raise ValueError("Input did not contain the expected 15 CBD zones")
    frame = join_weather_and_holidays(occupancy(db, zones), args.weather)
    quality = validate(frame, zones)

    raw = args.output / "data/raw/parking_events.parquet"
    clean = args.output / "data/clean/occupancy_15min.parquet"
    for target in [raw, clean]:
        target.parent.mkdir(parents=True, exist_ok=True)
    db.execute("""
        COPY (SELECT * FROM source_slice WHERE trim(AreaName) IN (SELECT unnest(?)))
        TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
    """, [zones, str(raw)])
    raw_rows = pq.ParquetFile(raw).metadata.num_rows
    valid_rows, occupied_events = db.execute("""
        SELECT count(*), count(*) FILTER (WHERE present)
        FROM events WHERE zone IN (SELECT unnest(?))
    """, [zones]).fetchone()
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), clean, compression="zstd")
    results = benchmark(db, raw, scratch)
    pd.DataFrame(results).to_csv(args.output / "csv_vs_parquet.csv", index=False)
    quality.update(raw_rows=raw_rows, valid_unique_events=valid_rows,
                   valid_occupied_events=occupied_events, raw_bytes=raw.stat().st_size,
                   clean_bytes=clean.stat().st_size, zones=ranking.to_dict("records"))
    (args.output / "data_quality.json").write_text(json.dumps(quality, indent=2) + "\n")
    db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, help="City CSV or ZIP. Downloads the ZIP if omitted.")
    parser.add_argument("--weather", type=Path, help="Open-Meteo JSON. Downloads it if omitted.")
    parser.add_argument("--output", type=Path, default=Path("."), help="Output project folder.")
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="parking-", dir=args.output) as temporary:
        scratch = Path(temporary)
        args.csv = args.csv or download(PARKING_URL, scratch / "melbourne.zip")
        args.weather = args.weather or download(WEATHER_URL, scratch / "weather.json")
        build(args, scratch)


if __name__ == "__main__":
    main()
