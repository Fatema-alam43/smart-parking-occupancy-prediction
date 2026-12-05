# Smart Parking Occupancy Prediction

Finding parking downtown wastes time and fuel. We built a system that predicts how full each parking zone will be 1 to 3 hours ahead and tells drivers where to go instead. It runs live on a real data stream and shows everything on a dashboard.

Final project for **SEP 6DA3 Data Analytics and Big Data**, McMaster University, Fall 2026. Group 2.

## What it does

- Cleans 42.7 million sensor readings from the City of Melbourne into 15 minute occupancy for 15 CBD zones
- Builds lag, rolling, calendar and weather features, and groups zones by their daily pattern with PCA and K-Means
- Forecasts occupancy 1, 2 and 3 hours ahead with LightGBM quantile models (P10, P50, P90)
- Replays the data as a live stream through Kafka, checks every reading in Node-RED and scores it in real time
- Warns when a zone is about to fill and suggests nearby zones, using a rule and a linear program
- Shows readings, forecasts, rejected data and advice on a Grafana dashboard

## Architecture

```
Producer ──► Kafka ──┬──► Node-RED (checks) ──┐
(replays             │                        ├──► InfluxDB ──► Grafana
 Aug 2019)           └──► Scorer (features +  ┘
                          model + advice)
```

Kafka, Node-RED, InfluxDB and Grafana run in Docker Compose. The producer and scorer are Python.

## Results

| | |
|---|---|
| Forecast error (MAE, 1 / 2 / 3 h) | 5.3 / 6.2 / 6.7 points, vs 7.55 for the baseline |
| Live forecast error | about 5.1 points |
| Readings stored | 41,760 for Aug 3–31, none lost or doubled |
| Time to store a reading | 353 ms on average (837 ms for a forecast) |
| Bad readings caught | 4 of 4, each with the right reason |

## Team

| Part | What | Who |
|---|---|---|
| 1 | Data preparation | Hasrat Mehjabin |
| 2 | EDA and features | Amir Almasi |
| 3 | Forecasting models | Debo Saka |
| 4 | Live pipeline (Kafka, Node-RED, InfluxDB, Grafana) | Fatema Alam |
| 5 | Driver advice (rules and linear program) | NAME |
| 6 | Dashboard and performance testing | NAME |

## Folders

```
Part1/   data cleaning, outputs occupancy_15min.parquet
Part2/   EDA, features.py, zone clusters
Part3/   LightGBM quantile models and predict()
Part4/   docker-compose.yml, producer.py, scorer.py, Node-RED flow
Part5/   recommend.py, alert rule and linear program
Part6/   Grafana dashboard, benchmark and bad reading tests
```

## How to run it

You need Docker Desktop and Python 3.10 or newer.

1. Download the 2019 sensor data from the [City of Melbourne Open Data portal](https://data.melbourne.vic.gov.au) and run Part 1 to make `occupancy_15min.parquet`. Then train the models in Part 3. The data and model files are not in this repo because of their size.
2. Set up Python:
   ```bash
   cd Part4
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt -r ../Part5/requirements.txt
   ```
3. Start the services:
   ```bash
   docker compose up -d
   ```
4. Install the dashboard, then start the scorer and the producer in separate terminals:
   ```bash
   cd ../Part6 && python install_dashboard.py
   python scorer_with_recommendations.py
   cd ../Part4 && python producer.py --speed 600
   ```
5. Open Grafana at http://localhost:3000 (admin / admin), Node-RED at http://localhost:1880 and InfluxDB at http://localhost:8087. Set the time range to August 2019.

The passwords in `docker-compose.yml` are for local use only.

## Data

City of Melbourne, On-street Car Parking Sensor Data 2019, from the City of Melbourne Open Data portal. We used June to August 2019 for 15 CBD zones and added weather and public holidays.
