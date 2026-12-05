"""Part 6: run every dashboard query against InfluxDB and report which ones work.

Grafana shows a small red triangle when a query fails. This script finds such problems
in one go: it reads the dashboard JSON, fills in the variables the way Grafana does,
runs each Flux query, and prints the number of rows or the error. It also checks that
Grafana has loaded the dashboard and the alert rule.

    python check_dashboard.py
    python check_dashboard.py --to "2019-08-30 19:46" --zone "Princes Theatre"
"""

from __future__ import annotations

import argparse
import base64
import json
import re
import urllib.request

import pandas as pd

import common

DASHBOARD = common.HERE / "grafana/dashboards/smart_parking.json"
ALERTS = common.HERE / "grafana/provisioning/alerting/smart_parking_alerts.yml"


def utc(text: str) -> str:
    return pd.Timestamp(text, tz=common.TZ).tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")


def prepare(query: str, variables: dict[str, str], start: str, stop: str) -> str:
    """Fill in ${...} variables and define Grafana's `v` record after any import lines."""
    for name, value in variables.items():
        query = query.replace("${" + name + "}", value)
    lines = query.split("\n")
    n_imports = sum(1 for line in lines if line.startswith("import "))
    v = f"v = {{timeRangeStart: {start}, timeRangeStop: {stop}, windowPeriod: 15m}}"
    return "\n".join(lines[:n_imports] + [v] + lines[n_imports:])


def run(query_api, flux: str) -> str:
    try:
        tables = query_api.query(flux)
    except Exception as exc:
        message = getattr(exc, "message", None) or str(exc)
        return "ERROR  " + " ".join(str(message).split())[:300]
    rows = sum(len(t.records) for t in tables)
    return f"ok     {rows:,} rows in {len(tables)} series" if rows else "empty  (no data for this time range)"


def grafana(url: str, path: str):
    req = urllib.request.Request(url + path, headers={
        "Authorization": "Basic " + base64.b64encode(b"admin:admin").decode()})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from", dest="start", default="2019-08-10 00:00", help="Melbourne time")
    ap.add_argument("--to", dest="stop", default="2019-09-01 03:00", help="Melbourne time")
    ap.add_argument("--zone", default="Princes Theatre")
    ap.add_argument("--horizon", default="1h")
    ap.add_argument("--threshold", default="0.9")
    ap.add_argument("--influx-url", default=common.INFLUX_URL)
    ap.add_argument("--grafana-url", default="http://localhost:3000")
    args = ap.parse_args()

    variables = {"zone": args.zone, "horizon": args.horizon, "threshold": args.threshold}
    start, stop = utc(args.start), utc(args.stop)
    client = common.influx_client(args.influx_url)
    query_api = client.query_api()
    print(f"Dashboard time range {args.start} to {args.stop} (Melbourne), zone {args.zone}\n")
    problems = 0
    for p in json.loads(DASHBOARD.read_text())["panels"]:
        for target in p.get("targets", []):
            result = run(query_api, prepare(target["query"], variables, start, stop))
            problems += result.startswith("ERROR")
            title = p["title"] + (f" [{target['refId']}]" if len(p["targets"]) > 1 else "")
            print(f"{result[:6]} {title}\n         {result[7:]}")

    rule = re.search(r"query: \|\n((?:\s{16}.*\n)+)", ALERTS.read_text())
    if rule:
        result = run(query_api, "\n".join(line[16:] for line in rule.group(1).splitlines()))
        problems += result.startswith("ERROR")
        print(f"{result[:6]} Alert rule query (newest 1-hour P50 per zone)\n         {result[7:]}")
    client.close()

    print("\nGrafana:")
    try:
        board = grafana(args.grafana_url, "/api/dashboards/uid/smart-parking")
        print(f"ok     dashboard loaded: {board['dashboard']['title']}, folder {board['meta'].get('folderTitle')}")
        rules = [r["title"] for r in grafana(args.grafana_url, "/api/v1/provisioning/alert-rules")]
        print(f"{'ok    ' if 'Zone filling soon' in rules else 'MISSING'} alert rules loaded: {rules}")
        problems += "Zone filling soon" not in rules
    except Exception as exc:
        problems += 1
        print(f"ERROR  could not read Grafana at {args.grafana_url}: {exc}")
    print(f"\n{'All checks passed.' if problems == 0 else f'{problems} problem(s) found: see the lines marked ERROR or MISSING.'}")


if __name__ == "__main__":
    main()
