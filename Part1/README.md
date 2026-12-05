# SEP 6DA3 Smart Parking Part 1

Parts 2, 3, and 4 can read `data/clean/occupancy_15min.parquet` directly with `pandas.read_parquet`. It contains one row per Melbourne zone and 15-minute slot. Convert timestamps to Melbourne local time for calendar features and to UTC for Kafka or InfluxDB timestamps as needed.

| Column | Type | Meaning |
| --- | --- | --- |
| timestamp | Time zone-aware timestamp | Start of the slot, Australia/Melbourne |
| zone | String | Source AreaName, trimmed |
| occupied | Integer | Distinct bays occupied at the slot start |
| capacity | Integer | Distinct bays with valid event records in the zone |
| occupancy_rate | Float | occupied divided by capacity, in the interval [0, 1] |
| temperature | Float | Open-Meteo ERA5 temperature in °C |
| rain | Float | Open-Meteo ERA5 hourly rain in mm |
| is_holiday | Boolean | Victoria public holiday on the Melbourne calendar date |

The table covers June 1 at 00:00 through August 31, 2019 at 23:45 Melbourne time. The three-month winter window has a constant UTC+10 offset. The script ranks the areas listed in `cbd_areas.txt` by deduplicated valid occupied events arriving during the study window. It retains the 15 busiest by that definition. The exact area names, capacities, activity counts, and validation results are in `data_quality.json`.

The raw layer at `data/raw/parking_events.parquet` keeps all original columns and values from the selected areas and dates, including the May 31 arrival rows needed to check stays that carry into June 1. Raw fields are stored as strings, with source blanks represented as nulls. The clean layer counts an occupied stay from arrival inclusive to departure exclusive. Overlapping intervals for one bay count once. Capacity is held fixed over the window. A bay with no occupied interval covering a slot contributes zero to the count, so incomplete sensor coverage can depress estimated occupancy. The table covers the selected observed bays.

## Rebuild from the original input

From the extracted directory, use Python 3.12 and allow about 12 GB of temporary disk space when starting from the city ZIP. The inputs are downloaded automatically if omitted.

```bash
python -m pip install -r requirements.txt
python prepare_data.py --weather data/raw/weather_2019.json
```

To use a downloaded city ZIP or an extracted CSV, add `--csv /path/to/city-file.zip` or provide the CSV path. To write into another directory, add `--output /path/to/project`. Extracted CSV and benchmark working files are temporary. The benchmark CSV summarizes median wall-clock reads of identical 10%, 50%, and 100% raw-layer subsets using PyArrow, with three timed reads after one warm-up per format. Exact byte counts and seconds are in `csv_vs_parquet.csv`.

`Part1_Data_Report.docx` is the editable report section. `Part1_Data_Slides.pptx` contains two editable slides for the group deck.

## Sources

- City of Melbourne, On-street Car Parking Sensor Data 2019, CC BY 4.0. [Dataset and source ZIP](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2019/)
- Open-Meteo, Historical Weather API, ERA5 for central Melbourne (−37.8136, 144.9631), timestamps retrieved in UTC. [API documentation](https://open-meteo.com/en/docs/historical-weather-api)
- Python Holidays, Australia with Victoria subdivision. [Package documentation](https://holidays.readthedocs.io/)
