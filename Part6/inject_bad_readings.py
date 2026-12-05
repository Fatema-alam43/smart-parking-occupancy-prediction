"""Part 6: send a few deliberately bad readings, to show the data quality panel working.

Each one reuses the newest timestamp already stored for the zone, so Node-RED rejects it
and writes a row to the `rejected` measurement, and the scorer ignores it as a duplicate.
Nothing valid is changed. Run it while the replay is going (or after it):

    python inject_bad_readings.py
"""

from __future__ import annotations

import argparse
import json
import time

import common


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--zone", default="Banks")
    ap.add_argument("--bootstrap", default=common.KAFKA_BOOTSTRAP)
    ap.add_argument("--topic", default=common.KAFKA_TOPIC)
    ap.add_argument("--influx-url", default=common.INFLUX_URL)
    args = ap.parse_args()

    from confluent_kafka import Producer

    client = common.influx_client(args.influx_url)
    flux = (f'from(bucket: "{common.INFLUX_BUCKET}") |> range(start: 2019-01-01T00:00:00Z, stop: 2020-01-01T00:00:00Z) '
            f'|> filter(fn: (r) => r._measurement == "occupancy" and r._field == "capacity" and r.zone == "{args.zone}") '
            f'|> last()')
    records = [rec for table in client.query_api().query(flux) for rec in table.records]
    client.close()
    if not records:
        raise SystemExit(f"No readings stored for zone {args.zone} yet. Start the replay first.")
    when, capacity = records[0].get_time().isoformat(), int(records[0].get_value())

    def reading(**changes) -> dict:
        msg = {"seq": -1, "timestamp": when, "zone": args.zone, "occupied": capacity // 2, "capacity": capacity,
               "occupancy_rate": 0.5, "temperature": 12.0, "rain": 0.0, "is_holiday": False,
               "sent_at_ms": int(time.time() * 1000)}
        msg.update(changes)
        return {k: v for k, v in msg.items() if v is not ...}

    bad = {
        "rate_out_of_range": reading(occupancy_rate=1.4),
        "occupied_over_capacity": reading(occupied=capacity + 6),
        "missing_capacity": reading(capacity=...),
        "late_or_duplicate": reading(),
    }
    producer = Producer({"bootstrap.servers": args.bootstrap})
    for reason, msg in bad.items():
        producer.produce(args.topic, key=args.zone, value=json.dumps(msg))
        print(f"sent a reading Node-RED should reject as: {reason}")
    producer.flush(10)
    print(f"Done. The 'Data quality flags' panel should list these within a few seconds (slot {when}).")


if __name__ == "__main__":
    main()
