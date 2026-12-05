# Part 6: Dashboard and Performance

Grafana dashboard, alert rule and performance tests for the Smart Parking pipeline.
Put this folder next to the others (`Part1` ... `Part5`, `Part6`). The Part 1 folder can keep a
longer name as long as it contains `Part1`.

## Status

All eight tasks are done. The report section is `Part6_Report.docx` and the slides are `Part6_Slides.pptx`.
The performance run of 4 December 2026 is in `results/`.

Known gap: in that run the "Advice for drivers" row showed No data, so no recommendations reached
InfluxDB. Check the scorer window for lines starting "Recommendation skipped:" before recording the demo.

## What is in this folder

| File | Purpose |
|---|---|
| `grafana/dashboards/smart_parking.json` | The dashboard "Smart Parking: live operations" (import it or let Grafana load it) |
| `grafana/provisioning/alerting/smart_parking_alerts.yml` | Alert rule "Zone filling soon" |
| `install_dashboard.py` | Copies those two files into `Part4/grafana/` |
| `scorer_with_recommendations.py` | Part 4's scorer plus Part 5's recommender in one process. Writes `forecast`, `recommendation` and `recommendation_summary` |
| `benchmark.py` | Replays the data at 1x, 10x, 100x, 1000x and full speed, then measures throughput and latency |
| `check_dashboard.py` | Runs every dashboard query against InfluxDB and checks Grafana loaded the dashboard and the alert |
| `inject_bad_readings.py` | Sends four bad readings so the data quality panel has something to show |
| `results/` | Filled by `benchmark.py` |

`Part4/scorer.py` in the shared folder does not call Part 5, so nothing writes `recommendation` yet.
`scorer_with_recommendations.py` fills that gap. If the team already has a scorer with Part 5 built in,
use that one and ignore this file.

## Run it

Make a Python environment on your own computer first (one copied from someone else does not work):

```
cd Part6
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r ../Part4/requirements.txt -r ../Part5/requirements.txt -r requirements.txt
```

Run `source Part6/.venv/bin/activate` in every Terminal window you use. Two things that stopped the
first run on a Mac:

* LightGBM needs `libomp`: `brew install libomp`.
* A Grafana already installed on the Mac holds port 3000, so the Docker one cannot start and Node-RED is
  cancelled with it. Stop it with `brew services stop grafana`, then check `docker compose ps` shows
  four services.

| Step | Where | Command |
|---|---|---|
| 1. Install the dashboard | Part6 | `python install_dashboard.py` |
| 2. Start clean | Part4 | `docker compose down -v` then `docker compose up -d` |
| 3. Scorer and recommender | Part6, terminal 2 | `python scorer_with_recommendations.py` |
| 4. Performance test | Part6, terminal 3 | `python benchmark.py` (about 15 minutes; `--quick` for about 5) |
| 5. Check the dashboard | Part6 | `python check_dashboard.py` |
| 6. Data quality demo | Part6 | `python inject_bad_readings.py` |

Open Grafana at http://localhost:3000 (admin / admin), folder Smart Parking, dashboard
"Smart Parking: live operations". The alert rule is under Alerting, Alert rules.

Step 4 replaces `producer.py` for the test run and leaves the whole test period (3 to 31 August 2019)
in InfluxDB. It prints the results table and saves it to `results/performance_summary.md`, with
`throughput.png` and `latency.png`. If mean latency comes out negative, the Docker clock was behind the
laptop clock for part of the run: report the median and p95 from `performance_results.csv` instead.

A replay only works from a clean start (step 2), because Node-RED and the scorer drop readings that are
not newer than the last one they saw. So do the performance run and the demo video as two separate runs.

### Demo video run

After step 2 and step 3, start Part 4's producer so the alert fires about 75 seconds in:

```
python ../Part4/producer.py --parquet <Part1 folder>/data/clean/occupancy_15min.parquet \
    --start 2019-08-03 --burst-until "2019-08-11 16:00" --speed 60
```

Princes Theatre's 1-hour P50 forecast passes 90% at 17:15 and 17:30 on Sunday 11 August, so the alert
is firing for about 30 real seconds at this speed. Use `--speed 30` for a one minute window.

## The dashboard

| Row | Panels |
|---|---|
| Right now | Replay clock, average occupancy, one bar per zone (green below 70%, yellow, orange, red from 90%) |
| Forecast for the selected zone | Actual line, P50 forecast and P10 to P90 band; table "Zones filling soon" |
| Advice for drivers | Part 5's alert text and LP plan per zone; LP totals for the next hour |
| Live model accuracy | MAE of forecasts against what happened, share of actuals inside the band, hourly MAE |
| Pipeline health | Stored vs rejected, messages in the last real minute, mean and p95 latency, readings per real minute, rejection reasons, Grafana alerts |

* **Time.** The replay keeps its 2019 timestamps, so the time range is August 2019. Every "now" panel
  shows the newest value inside the chosen range. Setting the range to end at a past moment shows the
  dashboard as it was then. The four links at the top right do this for the moments below.
* **Zones filling soon** looks at the hour after the replay clock. "Filling soon" means the P50 forecast
  reaches the threshold (90% by default). "Watch" means only the P90 forecast does.
* **Why the table is often empty:** over the whole replay the 1-hour P50 forecast reaches 90% only
  12 times (Princes Theatre 10, Windsor 2), because a median forecast is cautious near the top.
  The P90 forecast reaches 90% in 290 of 2,112 slots, which is why the Watch rows are there.

### Values to expect (from an offline replay of the same code)

Use these to confirm the panels are right, and to pick screenshots.

| Link | Average occupancy | Zones filling soon | Alert | LP: expected / redirected / extra walk |
|---|---|---|---|---|
| Sun 11 Aug 17:30 | 68% | Princes Theatre: Filling soon, P50 91%, P90 94%, peak 18:30 | Princes Theatre is almost full now, try Twin Towers (9 min walk). | 97 / 12 / 88.6 min |
| Thu 29 Aug 09:45 | 55% | none | none (LP still moves drivers from Hardware, Hyatt, McKillop, Supreme, Windsor) | 182 / 23 / 128.9 min |
| Fri 30 Aug 19:45 | 70% | Princes Theatre: Filling soon, P50 91%; Windsor: Watch, P50 88%, P90 92% | Princes Theatre is almost full now, try Twin Towers (9 min walk). | 146 / 20 / 169.0 min |

Whole period, default time range: MAE 5.31 (1h), 6.21 (2h), 6.64 (3h) percentage points;
actual inside the band 78.7%, 77.7%, 76.8%.

### Screenshots for the report and slides

1. Whole dashboard on the link "Fri 30 Aug 19:45 (alert)".
2. Forecast panel alone, zone Princes Theatre, time range 29 to 31 August (panel menu, View).
3. Rows "Live model accuracy" and "Pipeline health" on the link "Whole test period".
4. Alerting, Alert rules, "Zone filling soon" while it is firing (demo run), or its History tab afterwards.

Hide the side menu and use the kiosk mode (press `d` then `k`) for clean pictures.

## InfluxDB fields this part reads

| Measurement | Used for |
|---|---|
| `occupancy` | `occupancy_rate` (gauges, actual line, accuracy), `nodered_at_ms`, `sent_at_ms`, `latency_ms` (health, benchmark) |
| `forecast` | `p10`, `p50`, `p90` by `zone` and `horizon`; `scored_at_ms`, `latency_ms` |
| `recommendation` | `alert`, `lp_plan`, `p50_1h`, `demand`, `free_safe` |
| `recommendation_summary` | `drivers_expected`, `free_safe_total`, `redirected`, `unplaced`, `total_walk_min` |
| `rejected` | `count` by `reason` |

## Notes for the Discussion section

* A forecast is stored at the time it is about, so "forecast vs actual" is a join on zone and time.
* Grafana alert rules look at recent wall-clock time, and the replay is dated 2019. The rule sets its own
  time range and takes the newest forecast of each zone.
* Latency compares the laptop's clock (producer) with the clock inside Docker (Node-RED). A small offset
  between them shifts every latency by the same amount.
* A reading with a rate above 1 and a new timestamp would stop Part 4's `scorer.py` (the feature code
  refuses it). `scorer_with_recommendations.py` skips such readings.
* The scorer keeps its history in memory. After a restart it needs the replay from the start.
