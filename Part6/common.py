"""Part 6: shared settings and paths (same names as Part 4's README)."""

from __future__ import annotations

from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parent                      # the folder that holds Part1 ... Part6
PART4, PART5 = PROJECT / "Part4", PROJECT / "Part5"

INFLUX_URL = "http://localhost:8087"       # host port from Part 4's docker-compose.yml
INFLUX_TOKEN = "smartparking-token"
INFLUX_ORG = "smartparking"
INFLUX_BUCKET = "parking"
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "parking-occupancy"
TZ = "Australia/Melbourne"


def find_part1() -> Path:
    """Part 1's folder: 'Part1', or any sibling folder whose name contains 'Part1'."""
    rel = Path("data/clean/occupancy_15min.parquet")
    for folder in [PROJECT / "Part1", *sorted(PROJECT.glob("*Part1*"))]:
        if (folder / rel).exists():
            return folder
    raise SystemExit(f"Cannot find Part 1's {rel} next to {HERE.name}. "
                     f"Put the Part 1 folder in {PROJECT} (its name must contain 'Part1').")


def influx_client(url: str = INFLUX_URL, timeout_ms: int = 120_000):
    from influxdb_client import InfluxDBClient

    return InfluxDBClient(url=url, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=timeout_ms)
