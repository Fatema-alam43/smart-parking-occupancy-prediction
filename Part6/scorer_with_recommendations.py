"""Part 6: run Part 4's live scorer and Part 5's recommender in one process.

The dashboard needs three measurements in InfluxDB: `occupancy` (Node-RED),
`forecast` (Part 4's scorer) and `recommendation` (Part 5). This script is Part 4's
scorer loop with two additions:

  * every time all zones have a forecast for the same 15-minute slot, it calls Part 5's
    `recommend` and writes `recommendation` and `recommendation_summary`;
  * it skips readings whose occupancy rate is outside 0 to 1 (Node-RED flags them, and
    one of them would otherwise stop the feature code).

Use it in place of `python scorer.py`, from the Part6 folder:

    python scorer_with_recommendations.py
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict

import pandas as pd

import common

sys.path[:0] = [str(common.PART4), str(common.PART5)]
import scorer as part4  # noqa: E402  (adds Part 2 and Part 3 to the path itself)


class RecommendationBuffer:
    """Collects forecasts per slot until every zone has one, then runs Part 5."""

    def __init__(self, inputs, part5):
        self.inputs, self.part5 = inputs, part5
        self.zones = set(inputs.capacity)
        self.forecasts: dict[pd.Timestamp, list[pd.DataFrame]] = defaultdict(list)
        self.rates: dict[pd.Timestamp, dict[str, float]] = defaultdict(dict)
        self.written = 0

    def add(self, forecasts: pd.DataFrame, rates: dict[tuple[str, pd.Timestamp], float]) -> list:
        """Returns InfluxDB points for every slot that just became complete."""
        for (zone, ts), rate in rates.items():
            self.rates[ts][zone] = rate
        for ts, rows in forecasts.groupby("timestamp"):
            self.forecasts[ts].append(rows)
        points = []
        for ts in sorted(self.forecasts):
            rows = pd.concat(self.forecasts[ts], ignore_index=True)
            if set(rows["zone"]) >= self.zones and set(self.rates[ts]) >= self.zones:
                rows = rows[rows["zone"].isin(self.zones)]
                per_zone, _plan, summary = self.part5.recommend(rows, self.rates[ts], self.inputs)
                points.extend(self.part5.influx_points(per_zone, summary))
                self.written += 1
                self._forget(ts)
        return points

    def _forget(self, done: pd.Timestamp) -> None:
        """Drop the finished slot and any older, incomplete one."""
        for store in (self.forecasts, self.rates):
            for ts in [t for t in store if t <= done]:
                del store[ts]


def valid(msg: dict) -> bool:
    try:
        return 0.0 <= float(msg["occupancy_rate"]) <= 1.0 and bool(msg["zone"]) and bool(msg["timestamp"])
    except (KeyError, TypeError, ValueError):
        return False


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=common.KAFKA_BOOTSTRAP)
    ap.add_argument("--topic", default=common.KAFKA_TOPIC)
    ap.add_argument("--group", default="scorer", help="Kafka consumer group; copies with the same group share the zones")
    ap.add_argument("--influx-url", default=common.INFLUX_URL)
    ap.add_argument("--batch", type=int, default=500, help="max Kafka messages per scoring round")
    ap.add_argument("--no-recommendations", action="store_true", help="forecasts only, like Part 4's scorer.py")
    args = ap.parse_args()

    from confluent_kafka import Consumer
    from influxdb_client.client.write_api import SYNCHRONOUS

    scorer = part4.LiveScorer(part4.load_bundle(part4.PROJECT / "Part3/models/lgbm_quantile_bundle.joblib"),
                              part4.load_zone_clusters(part4.PROJECT / "Part2/zone_clusters.csv"))
    print(f"Loaded model for {len(scorer.bundle['zones'])} zones, horizons {list(scorer.bundle['horizons'])}")

    buffer = None
    if not args.no_recommendations:
        import recommend as part5

        buffer = RecommendationBuffer(part5.load_inputs(common.PART5), part5)
        print(f"Part 5 recommender loaded for {len(buffer.zones)} zones")

    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": args.group,
                         "auto.offset.reset": "earliest", "enable.auto.commit": True})
    consumer.subscribe([args.topic])
    influx = common.influx_client(args.influx_url)
    writer = influx.write_api(write_options=SYNCHRONOUS)
    print(f"Listening on {args.topic} ... (Ctrl+C to stop)")

    last_report, written, skipped = time.time(), 0, 0
    try:
        while True:
            batch = consumer.consume(num_messages=args.batch, timeout=1.0)
            new, sent_at, rates = defaultdict(set), {}, {}
            for m in batch:
                if m.error():
                    print("Kafka error:", m.error())
                    continue
                try:
                    msg = json.loads(m.value())
                    if not valid(msg):
                        skipped += 1
                        continue
                    ts = scorer.add(msg)
                except (ValueError, KeyError, TypeError) as exc:
                    print("Skipped bad message:", exc)
                    continue
                if ts is not None:
                    zone = str(msg["zone"])
                    new[zone].add(ts)
                    sent_at[(zone, ts)] = msg.get("sent_at_ms")
                    rates[(zone, ts)] = float(msg["occupancy_rate"])
            if not new:
                continue
            forecasts = scorer.score(new)
            if forecasts.empty:
                continue
            points = list(part4.forecast_points(forecasts, sent_at, int(time.time() * 1000)))
            writer.write(bucket=common.INFLUX_BUCKET, record=points)
            written += len(points)
            if buffer is not None:
                try:
                    advice = buffer.add(forecasts, rates)
                except Exception as exc:  # never let advice stop the forecasts
                    print("Recommendation skipped:", exc)
                    advice = []
                if advice:
                    writer.write(bucket=common.INFLUX_BUCKET, record=advice)
                    for p in advice:
                        text = p._fields.get("alert")
                        if text:
                            print("  ALERT", text)
            if time.time() - last_report > 5:
                latest = forecasts["timestamp"].max()
                print(f"{latest:%a %Y-%m-%d %H:%M}  forecasts written={written:,}  "
                      f"recommendation slots={buffer.written if buffer else 0:,}  "
                      f"skipped invalid={skipped}  stats={scorer.stats}", flush=True)
                last_report = time.time()
    except KeyboardInterrupt:
        print("Stopping. Final stats:", scorer.stats)
    finally:
        consumer.close()
        influx.close()


if __name__ == "__main__":
    main()
