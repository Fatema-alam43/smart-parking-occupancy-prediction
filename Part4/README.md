# Part 4: Live Pipeline (Fatema Alam)

Replays the test period (Aug 11 to Aug 31, 2019) as if it were live, and writes
real time forecasts to InfluxDB for Parts 5 and 6.

```
producer.py ──► Kafka topic "parking-occupancy" (3 partitions, key = zone)
                   ├──► Node-RED: validate ──► InfluxDB "occupancy"  (+ "rejected")
                   └──► scorer.py: Part 2 make_features + Part 3 predict ──► InfluxDB "forecast"
                                                                    Grafana reads InfluxDB
```

## 1. Folder layout

Put this folder next to the other parts. The scripts find the other parts by these paths:

```
SmartParking/
  Part1/data/clean/occupancy_15min.parquet     (from Part 1)
  Part2/features.py, Part2/zone_clusters.csv   (from Part 2)
  Part3/predict.py, Part3/models/lgbm_quantile_bundle.joblib   (from Part 3)
  Part4/   <- this folder
```

## 2. One time setup

1. Install Docker Desktop and start it.
2. Use the same Python environment as Part 3 (same LightGBM version), then:
   `pip install -r requirements.txt`
3. Check that Parts 1, 2 and 3 plug in, no Docker needed:
   `python check_integration.py`
   It must end with `PASS`.

## 3. Run the pipeline (4 terminal windows, all in Part4)

| Step | Command | Check |
|---|---|---|
| 1. Start the stack | `docker compose up -d` | `docker compose ps` shows 4 services running |
| 2. Start the scorer | `python scorer.py` | prints "Listening on parking-occupancy" |
| 3. Start the replay | `python producer.py --start 2019-08-03 --burst-until 2019-08-11 --speed 60` | prints BURST lines, then LIVE lines |
| 4. Watch | Node-RED http://localhost:1880, Grafana http://localhost:3000 (admin / admin) | dashboard "Smart Parking: pipeline check" fills in |

* The first 8 days (Aug 3 to Aug 10) are sent in a burst. They give the scorer the
  one week of history that `lag_1w` needs. Forecasts start on Aug 10.
* `--speed 60` = one simulated hour per real minute (15 s per slot). The 21 test days take
  about 8.5 hours, so for the demo video use `--speed 600` (10 sim hours a minute) or
  pick a shorter `--end`, for example `--end 2019-08-14`.
* InfluxDB UI: http://localhost:8086 (admin / smartparking123). Token: `smartparking-token`.
* Grafana time range is August 2019, because the data keeps its real 2019 timestamps.

To replay again from a clean start: `docker compose down -v`, then steps 1 to 3.

## 4. InfluxDB format (for Parts 5 and 6)

Org `smartparking`, bucket `parking`, token `smartparking-token`, URL `http://localhost:8086`
(inside Docker: `http://influxdb:8086`).

| Measurement | Written by | Tags | Fields | Time |
|---|---|---|---|---|
| `occupancy` | Node-RED | `zone` | `occupancy_rate` (0-1), `occupied`, `capacity`, `temperature`, `rain`, `is_holiday`, `sent_at_ms`, `nodered_at_ms`, `latency_ms` | the 15 min slot |
| `forecast` | scorer.py | `zone`, `horizon` (`1h`, `2h`, `3h`) | `p10`, `p50`, `p90` (0-1), `issued_at_ms`, `scored_at_ms`, `latency_ms` | the slot the forecast is about (target time) |
| `rejected` | Node-RED | `zone`, `reason` | `count`, `nodered_at_ms` | the slot of the bad reading |

* Forecast vs actual (live MAE, Part 6): join `forecast` and `occupancy` on zone and `_time`.
* Latency (Part 6): `latency_ms` = wall clock from producer send to the write. Producer
  throughput is printed by `producer.py` (msg/s); try `--speed 600` and `--speed 6000`.
* Part 5 writes its results as measurement `recommendation`, same bucket.

## 5. What each file does

| File | Purpose |
|---|---|
| `docker-compose.yml` | Kafka (KRaft, no ZooKeeper), InfluxDB 2.7, Node-RED 3.1, Grafana 10.4 |
| `producer.py` | Reads Part 1's Parquet, sends one JSON message per zone per slot, keyed by zone, with `sent_at_ms` |
| `nodered/flows.json` | Kafka consumer, validation (required fields, rate 0-1, occupied <= capacity, late or duplicate), InfluxDB write |
| `scorer.py` | Keeps 700 slots per zone in memory, calls Part 2's `make_features` and Part 3's `predict`, writes forecasts |
| `check_integration.py` | Offline test: live path and batch path must give identical forecasts |
| `grafana/` | InfluxDB data source and a starter "pipeline check" dashboard (Part 6 builds the full one) |

## 6. Problems to note for the Discussion section

* The weekly lag needs 672 earlier slots, so the replay starts a week early (warm-up burst).
* Kafka keeps order only inside a partition, so the zone is the message key.
* A restarted consumer can see a message twice: Node-RED and the scorer both drop
  readings that are not newer than the last one for that zone.
* A missing slot would shift every lag, so the scorer fills it with the last reading and counts it.
* The model bundle must be loaded with the same LightGBM version that saved it.
* Add your own: anything that broke while you ran it, and how you fixed it.
