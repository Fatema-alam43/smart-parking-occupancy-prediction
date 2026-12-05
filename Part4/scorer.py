"""Part 4: live scoring service.

Reads occupancy messages from Kafka, keeps the last ~7 days per zone in memory,
builds features with Part 2's `make_features`, forecasts with Part 3's
`predict`, and writes P10/P50/P90 for 1, 2 and 3 hours ahead to InfluxDB.

InfluxDB format (agreed with Parts 5 and 6):
    measurement  forecast
    tags         zone, horizon ("1h" | "2h" | "3h")
    fields       p10, p50, p90 (occupancy rate 0-1), issued_at_ms (int, slot the
                 forecast was made at), scored_at_ms (int, wall clock), latency_ms
                 (int, producer send -> forecast written)
    time         target_time (the slot the forecast is about)

Example:
    python scorer.py
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict, deque
from pathlib import Path

import pandas as pd

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "Part2"))
sys.path.insert(0, str(PROJECT / "Part3"))

from features import LAGS, ROLLING_WINDOWS, load_zone_clusters, make_features  # noqa: E402  (Part 2)
from predict import load_bundle, predict  # noqa: E402  (Part 3)

TZ = "Australia/Melbourne"
SLOT = pd.Timedelta(minutes=15)
# lag_1w needs 672 earlier slots; keep a little extra.
HISTORY = max(LAGS.values()) + max(ROLLING_WINDOWS.values()) + 16
COLUMNS = ["timestamp", "zone", "occupancy_rate", "temperature", "rain", "is_holiday"]


class LiveScorer:
    """Holds per-zone history and turns new readings into forecasts.

    Kept free of Kafka and InfluxDB so it can be tested offline.
    """

    def __init__(self, bundle: dict, zone_clusters: dict[str, int]):
        self.bundle = bundle
        self.zone_clusters = zone_clusters
        self.history: dict[str, deque] = defaultdict(lambda: deque(maxlen=HISTORY))
        self.stats = {"received": 0, "late_or_duplicate": 0, "gap_slots_filled": 0,
                      "warming_up": 0, "scored_rows": 0, "unknown_zone": 0}

    def add(self, msg: dict) -> pd.Timestamp | None:
        """Store one reading. Returns its timestamp if it is new, else None."""
        self.stats["received"] += 1
        zone = str(msg["zone"])
        if zone not in self.zone_clusters:
            self.stats["unknown_zone"] += 1
            return None
        ts = pd.Timestamp(msg["timestamp"]).tz_convert(TZ)
        rows = self.history[zone]
        if rows and ts <= rows[-1]["timestamp"]:
            self.stats["late_or_duplicate"] += 1          # Kafka redelivery or out-of-order
            return None
        # A missing slot would shift every lag by one position, so fill it with the
        # last known reading (and count it) to keep the 15-minute grid regular.
        while rows and ts - rows[-1]["timestamp"] > SLOT:
            filler = dict(rows[-1])
            filler["timestamp"] = rows[-1]["timestamp"] + SLOT
            rows.append(filler)
            self.stats["gap_slots_filled"] += 1
        rows.append({
            "timestamp": ts, "zone": zone,
            "occupancy_rate": float(msg["occupancy_rate"]),
            "temperature": msg.get("temperature"), "rain": msg.get("rain"),
            "is_holiday": bool(msg.get("is_holiday", False)),
        })
        return ts

    def score(self, new: dict[str, set]) -> pd.DataFrame:
        """Forecast every newly arrived (zone, timestamp) that has full history."""
        zones = [z for z in new if len(self.history[z]) > max(LAGS.values())]
        self.stats["warming_up"] += sum(len(v) for z, v in new.items() if z not in zones)
        if not zones:
            return pd.DataFrame()
        buffer = pd.DataFrame([r for z in zones for r in self.history[z]], columns=COLUMNS)
        buffer["temperature"] = buffer["temperature"].astype(float)
        buffer["rain"] = buffer["rain"].astype(float)
        feats = make_features(buffer, self.zone_clusters, include_targets=False)
        wanted = pd.Series(list(zip(feats["zone"], feats["timestamp"]))).isin(
            {(z, t) for z in zones for t in new[z]}).to_numpy()
        ready = feats[wanted & feats["feature_complete"].to_numpy()]
        self.stats["warming_up"] += int(wanted.sum() - len(ready))
        if ready.empty:
            return pd.DataFrame()
        self.stats["scored_rows"] += len(ready)
        return predict(ready, self.bundle)


def forecast_points(forecasts: pd.DataFrame, sent_at: dict, now_ms: int):
    """Turn Part 3's forecast table into InfluxDB points."""
    from influxdb_client import Point, WritePrecision

    for r in forecasts.itertuples(index=False):
        sent = sent_at.get((r.zone, r.timestamp))
        point = (Point("forecast").tag("zone", r.zone).tag("horizon", r.horizon)
                 .field("p10", float(r.p10)).field("p50", float(r.p50)).field("p90", float(r.p90))
                 .field("issued_at_ms", int(r.timestamp.timestamp() * 1000))
                 .field("scored_at_ms", now_ms)
                 .time(int(r.target_time.timestamp() * 1000), WritePrecision.MS))
        if sent is not None:
            point = point.field("latency_ms", now_ms - int(sent))
        yield point


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bundle", type=Path, default=PROJECT / "Part3/models/lgbm_quantile_bundle.joblib")
    ap.add_argument("--clusters", type=Path, default=PROJECT / "Part2/zone_clusters.csv")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="parking-occupancy")
    ap.add_argument("--group", default="scorer")
    ap.add_argument("--influx-url", default="http://localhost:8087")
    ap.add_argument("--influx-token", default="smartparking-token")
    ap.add_argument("--influx-org", default="smartparking")
    ap.add_argument("--influx-bucket", default="parking")
    ap.add_argument("--batch", type=int, default=500, help="max Kafka messages per scoring round")
    args = ap.parse_args()

    from confluent_kafka import Consumer
    from influxdb_client import InfluxDBClient
    from influxdb_client.client.write_api import SYNCHRONOUS

    scorer = LiveScorer(load_bundle(args.bundle), load_zone_clusters(args.clusters))
    print(f"Loaded model for {len(scorer.bundle['zones'])} zones, horizons {list(scorer.bundle['horizons'])}")

    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": args.group,
                         "auto.offset.reset": "earliest", "enable.auto.commit": True})
    consumer.subscribe([args.topic])
    influx = InfluxDBClient(url=args.influx_url, token=args.influx_token, org=args.influx_org)
    writer = influx.write_api(write_options=SYNCHRONOUS)
    print(f"Listening on {args.topic} ... (Ctrl+C to stop)")

    last_report, written = time.time(), 0
    try:
        while True:
            batch = consumer.consume(num_messages=args.batch, timeout=1.0)
            new, sent_at = defaultdict(set), {}
            for m in batch:
                if m.error():
                    print("Kafka error:", m.error())
                    continue
                try:
                    msg = json.loads(m.value())
                    ts = scorer.add(msg)
                except (ValueError, KeyError, TypeError) as exc:
                    print("Skipped bad message:", exc)
                    continue
                if ts is not None:
                    new[str(msg["zone"])].add(ts)
                    sent_at[(str(msg["zone"]), ts)] = msg.get("sent_at_ms")
            if new:
                forecasts = scorer.score(new)
                if not forecasts.empty:
                    points = list(forecast_points(forecasts, sent_at, int(time.time() * 1000)))
                    writer.write(bucket=args.influx_bucket, record=points)
                    written += len(points)
                    if time.time() - last_report > 5:
                        latest = forecasts["timestamp"].max()
                        print(f"{latest:%a %Y-%m-%d %H:%M}  forecasts written={written:,}  "
                              f"stats={scorer.stats}", flush=True)
                        last_report = time.time()
    except KeyboardInterrupt:
        print("Stopping. Final stats:", scorer.stats)
    finally:
        consumer.close()
        influx.close()


if __name__ == "__main__":
    main()
