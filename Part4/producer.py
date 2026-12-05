"""Part 4: replay Part 1's clean occupancy table into Kafka as if it were live.

Each 15-minute slot becomes one JSON message per zone on the topic
`parking-occupancy`, keyed by zone so every zone keeps its order inside one
Kafka partition.

Two phases:
  * warm-up  (start -> --burst-until): sent as fast as possible, so the scorer
    gets the one week of history the lag_1w feature needs.
  * live     (--burst-until -> end):   paced by --speed (simulated seconds per
    real second). --speed 60 means one simulated hour per real minute.

Example:
    python producer.py --start 2019-08-03 --burst-until 2019-08-11 --speed 60
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pandas as pd

TZ = "Australia/Melbourne"
SLOT_SECONDS = 15 * 60
PROJECT = Path(__file__).resolve().parents[1]
DEFAULT_PARQUET = PROJECT / "Part1" / "data" / "clean" / "occupancy_15min.parquet"


def load_slots(parquet: Path, start: str, end: str) -> pd.DataFrame:
    """Read Part 1's table and keep [start, end) sorted by time then zone."""
    df = pd.read_parquet(parquet)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    if df["timestamp"].dt.tz is None:
        df["timestamp"] = df["timestamp"].dt.tz_localize(TZ)
    df["timestamp"] = df["timestamp"].dt.tz_convert(TZ)
    lo, hi = pd.Timestamp(start, tz=TZ), pd.Timestamp(end, tz=TZ)
    df = df[(df["timestamp"] >= lo) & (df["timestamp"] < hi)]
    if df.empty:
        raise SystemExit(f"No rows between {start} and {end} in {parquet}")
    return df.sort_values(["timestamp", "zone"]).reset_index(drop=True)


def to_message(row: pd.Series, seq: int) -> dict:
    """One Kafka message. Field names match Part 1's columns."""
    return {
        "seq": seq,
        "timestamp": row["timestamp"].isoformat(),
        "zone": str(row["zone"]),
        "occupied": int(row["occupied"]),
        "capacity": int(row["capacity"]),
        "occupancy_rate": float(row["occupancy_rate"]),
        "temperature": None if pd.isna(row["temperature"]) else float(row["temperature"]),
        "rain": None if pd.isna(row["rain"]) else float(row["rain"]),
        "is_holiday": bool(row["is_holiday"]),
        "sent_at_ms": int(time.time() * 1000),   # wall clock, for latency tests (Part 6)
    }


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    for name, future in futures.items():
        try:
            future.result()
            print(f"Created topic {name} with {partitions} partitions")
        except Exception as exc:  # topic created meanwhile by someone else
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parquet", type=Path, default=DEFAULT_PARQUET)
    ap.add_argument("--start", default="2019-08-03", help="first slot to send (Melbourne date)")
    ap.add_argument("--burst-until", default="2019-08-11", help="send everything before this as fast as possible")
    ap.add_argument("--end", default="2019-09-01", help="stop before this date")
    ap.add_argument("--speed", type=float, default=60.0, help="simulated seconds per real second (60 = 1 h per minute)")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="parking-occupancy")
    ap.add_argument("--partitions", type=int, default=3)
    args = ap.parse_args()

    from confluent_kafka import Producer

    df = load_slots(args.parquet, args.start, args.end)
    burst_until = pd.Timestamp(args.burst_until, tz=TZ)
    zones = df["zone"].nunique()
    slots = df["timestamp"].nunique()
    print(f"Replaying {len(df):,} readings: {slots:,} slots x {zones} zones, "
          f"{df.timestamp.min()} -> {df.timestamp.max()}")
    print(f"Warm-up burst until {burst_until}, then {args.speed:g}x "
          f"({SLOT_SECONDS / args.speed:.1f} s per slot)")

    ensure_topic(args.bootstrap, args.topic, args.partitions)
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 5, "acks": "all"})
    failures = []

    def on_delivery(err, msg):
        if err is not None:
            failures.append(str(err))

    seq, sent, started = 0, 0, time.time()
    last_day = None
    try:
        for ts, slot in df.groupby("timestamp", sort=True):
            live = ts >= burst_until
            slot_started = time.time()
            for _, row in slot.iterrows():
                seq += 1
                msg = to_message(row, seq)
                producer.produce(args.topic, key=msg["zone"], value=json.dumps(msg), on_delivery=on_delivery)
                producer.poll(0)
                sent += 1
            if live:
                producer.flush(10)
                pause = SLOT_SECONDS / args.speed - (time.time() - slot_started)
                if pause > 0:
                    time.sleep(pause)
            if ts.date() != last_day:
                last_day = ts.date()
                rate = sent / max(time.time() - started, 1e-6)
                print(f"{'LIVE ' if live else 'BURST'} {ts:%a %Y-%m-%d}  sent={sent:,}  "
                      f"({rate:,.0f} msg/s)  failures={len(failures)}", flush=True)
    except KeyboardInterrupt:
        print("Stopped by user")
    finally:
        producer.flush(30)
    elapsed = time.time() - started
    print(f"Done: {sent:,} messages in {elapsed:,.1f} s ({sent / max(elapsed, 1e-6):,.0f} msg/s), "
          f"{len(failures)} delivery failures")


if __name__ == "__main__":
    main()
