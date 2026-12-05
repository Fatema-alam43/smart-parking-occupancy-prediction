# Part 6: performance results

Run on 2026-12-04 18:22, Darwin arm64, Python 3.9.6. Full plan, 41,760 readings replayed.

## Producer -> Kafka -> Node-RED -> InfluxDB (measurement `occupancy`)

| Speed | Target msg/s | Sent msg/s | Arrived msg/s | Mean latency (ms) | p95 latency (ms) | Slowest (ms) | Kept up |
|---|---|---|---|---|---|---|---|
| warm-up | - | 99,310 | 7,129 | 1,170 | 1,580 | 1,582 | no |
| 1x | 1 | 1 | 1 | 25 | 42 | 49 | yes |
| 10x | 10 | 10 | 10 | 16 | 30 | 102 | yes |
| 100x | 100 | 100 | 103 | -126 | 21 | 86 | yes |
| 1000x | 1,000 | 1,001 | 1,000 | -1,849 | 10 | 30 | no |
| max | - | 194,595 | 6,010 | 654 | 1,177 | 1,178 | yes |

## Producer -> Kafka -> scorer -> InfluxDB (measurement `forecast`)

| Speed | Target msg/s | Sent msg/s | Arrived msg/s | Mean latency (ms) | p95 latency (ms) | Slowest (ms) | Kept up |
|---|---|---|---|---|---|---|---|
| warm-up | - | 12,414 | 526 | 549 | 673 | 1,754 | no |
| 1x | 1 | 1 | 1 | 565 | 998 | 1,019 | yes |
| 10x | 10 | 10 | 10 | 607 | 1,059 | 1,103 | yes |
| 100x | 100 | 100 | 99 | 730 | 1,195 | 5,125 | no |
| 1000x | 1,000 | 1,001 | 754 | 362 | 557 | 1,246 | no |
| max | - | 194,595 | 1,162 | 836 | 2,695 | 2,696 | no |

Sent msg/s is what the producer achieved. Arrived msg/s counts messages in InfluxDB, divided by the time from the first send to the last arrival. Kept up = every message arrived and the median delay of the last fifth of the phase was less than 1 second above the first fifth.

## Storage format (Part 1): CSV vs Parquet

| Share of slice | Rows | CSV (MB) | Parquet (MB) | CSV load (s) | Parquet load (s) | Size ratio |
|---|---|---|---|---|---|---|
| 10% | 499,260 | 88.3 | 8.0 | 0.063 | 0.074 | 11.0x |
| 50% | 2,496,304 | 434.5 | 39.1 | 0.481 | 0.300 | 11.1x |
| 100% | 4,992,608 | 869.3 | 79.4 | 0.930 | 0.633 | 10.9x |
