# Part 5: Recommendation (prescriptive part)

Turns the occupancy forecasts from Part 4 into advice for drivers, in two ways:

1. **Rule-based alert.** If a zone's 1-hour P50 forecast is 90% or more, estimate when it
   fills up and suggest the nearest zone whose forecast stays below 70%.
   Example: "Banks will be full in about 25 minutes, try Family (2 min walk)."
2. **Linear program (PuLP, as in Lab 3).** Send the drivers expected in the next hour to
   zones with free space, at the lowest total walking time.

It runs inside Part 4's live scorer: every time all 15 zones have a forecast for the same
15-minute slot, it writes the results to InfluxDB.

## Steps

All commands are run from the `Part5` folder, with the Part 4 environment active
(`source ../Part4/.venv/bin/activate`).

1. **Install:** `pip install -r requirements.txt`
2. **Fill in `zone_locations.csv`** with the latitude and longitude of each zone.
   * Run `python build_part5_inputs.py` once. It lists the main streets of each zone
     from Part 1's raw data (if `Part1/data/raw/parking_events.parquet` is there).
   * Search those streets in Google Maps, right-click the middle of the zone, and click the
     first line (for example `-37.8148, 144.9586`) to copy it.
   * Paste into the `lat` and `lon` columns and write how you found it in `how_found`.
3. **Build the inputs:** `python build_part5_inputs.py` again. It writes:
   * `walk_minutes.csv`: walking time between every pair of zones
     (straight line distance x 1.3 for streets, at 80 m per minute)
   * `arrival_profile.csv`: expected cars arriving per zone per hour, weekday or weekend,
     from the history **before** Aug 11 (the test period), so nothing leaks from the future
   * `zone_capacity.csv`: bays per zone, from Part 1
4. **Worked example for the report:** `python peak_example.py`
   (picks the busiest weekday morning slot in the test period, or use
   `--when "2019-08-13 08:00"`). Saves `peak_example.md` and two CSV files.
5. **Run it live:** restart `python scorer.py` in Part 4. It prints
   "Part 5 recommender loaded" and then any alerts as they happen.

## InfluxDB output (for Part 6)

| Measurement | Tags | Fields | Time |
|---|---|---|---|
| `recommendation` | `zone` | `alert` (text, empty if no alert), `suggested_zone`, `suggested_walk_min`, `minutes_to_full` (-1 = not filling), `p50_1h`, `p90_1h`, `free_safe`, `demand`, `lp_stay`, `lp_redirected`, `lp_received`, `lp_plan` (text, e.g. "Family: 5, Mint: 7") | the forecast slot |
| `recommendation_summary` | `status` | `drivers_expected`, `free_safe_total`, `redirected`, `unplaced`, `total_walk_min` | the forecast slot |

## The LP in simple math (for the report)

For every forecast time:

* `demand[i]` = drivers expected to arrive at zone *i* in the next hour (`arrival_profile.csv`)
* `free[j]` = capacity[j] x (1 - P90 forecast for zone *j*), rounded down.
  Using P90 (the high forecast) means we only promise bays that are very likely free.
* `walk[i, j]` = walking minutes from zone *i* to zone *j* (0 when *i* = *j*)

Decide `x[i, j]` = drivers who wanted zone *i* and are sent to zone *j*, and
`u[i]` = drivers from zone *i* who cannot be placed.

* **Goal:** minimise  sum of walk[i, j] x x[i, j]  +  1000 x sum of u[i]
* **Every driver is handled:** for each zone *i*, sum over *j* of x[i, j] + u[i] = demand[i]
* **No zone is overfilled:** for each zone *j*, sum over *i* of x[i, j] <= free[j]
* x and u are 0 or more

The big penalty on `u` means the model only leaves a driver unplaced when there is truly
no free bay anywhere. This is a transportation problem, so the best solution is already in
whole drivers.

## Limits to mention in the report

* Arrivals are estimated from increases in occupied bays, so they undercount a little
  (a car leaving and another arriving in the same 15 minutes cancel out).
* Walking time uses straight-line distance x 1.3, not the real street route.
* Zone locations are one point per zone (the middle of its streets).
* Optional extension not built: a stochastic version that plans for the P10, P50 and P90
  forecasts as three scenarios.
