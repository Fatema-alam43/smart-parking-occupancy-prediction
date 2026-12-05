"""Part 6: measure throughput and latency of the live pipeline.

Replays Part 1's clean table into Kafka in phases, each at a different speed, and then
reads back from InfluxDB how fast and how late every message arrived on the two paths:

    producer -> Kafka -> Node-RED -> InfluxDB `occupancy`     (reading stored)
    producer -> Kafka -> scorer   -> InfluxDB `forecast`      (forecast written)

Speeds are multiples of Part 4's default (`--speed 60`, one simulated hour per real
minute, which is 1 message per second for 15 zones):

    warm-up   3 Aug to 11 Aug   as fast as possible (gives the scorer its week of history)
    1x        speed 60          1 msg/s
    10x       speed 600         10 msg/s
    100x      speed 6000        100 msg/s
    1000x     speed 60000       1,000 msg/s
    max       no pauses         as fast as the producer can send

Latency of a message = time it landed in InfluxDB minus `sent_at_ms` set by the producer.
A phase "kept up" when every message was stored and the delay did not grow during the phase.

Before running (all from a clean start, because Node-RED and the scorer drop readings
that are not newer than the last one they saw):

    cd ../Part4 && docker compose down -v && docker compose up -d
    cd ../Part6 && python scorer_with_recommendations.py        (second terminal)
    python benchmark.py                                         (third terminal, about 15 minutes)

`--quick` runs shorter phases (about 5 minutes) and stops on 18 Aug.
Results go to the `results` folder: performance_results.csv, performance_summary.md,
throughput.png, latency.png and benchmark_run.json.
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
import pandas as pd

import common

sys.path.insert(0, str(common.PART4))
from producer import SLOT_SECONDS, ensure_topic, load_slots, to_message  # noqa: E402  (Part 4)

BASE_SPEED = 60          # Part 4's default: one simulated hour per real minute
RESULTS = common.HERE / "results"


@dataclass
class Phase:
    name: str
    start: str
    end: str
    speed: float | None          # simulated seconds per real second; None = no pauses
    sent: int = 0
    send_started_ms: int = 0
    send_finished_ms: int = 0
    failures: int = 0

    @property
    def label(self) -> str:
        return self.name if self.speed is None else f"{self.speed / BASE_SPEED:g}x"


FULL = [("warm-up", "2019-08-03", "2019-08-11", None),
        ("1x", "2019-08-11 00:00", "2019-08-11 05:00", 60),
        ("10x", "2019-08-11 05:00", "2019-08-13 00:00", 600),
        ("100x", "2019-08-13", "2019-08-20", 6000),
        ("1000x", "2019-08-20", "2019-08-27", 60000),
        ("max", "2019-08-27", "2019-09-01", None)]
QUICK = [("warm-up", "2019-08-03", "2019-08-11", None),
         ("1x", "2019-08-11 00:00", "2019-08-11 02:00", 60),
         ("10x", "2019-08-11 02:00", "2019-08-11 12:00", 600),
         ("100x", "2019-08-11 12:00", "2019-08-13 12:00", 6000),
         ("1000x", "2019-08-13 12:00", "2019-08-16", 60000),
         ("max", "2019-08-16", "2019-08-18", None)]


# ----------------------------------------------------------------------------- InfluxDB
def utc(ts: str | pd.Timestamp) -> str:
    t = pd.Timestamp(ts)
    t = t.tz_localize(common.TZ) if t.tzinfo is None else t
    return t.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")


def count(query_api, measurement: str, field: str, start, stop, extra: str = "") -> int:
    flux = (f'from(bucket: "{common.INFLUX_BUCKET}") |> range(start: {utc(start)}, stop: {utc(stop)}) '
            f'|> filter(fn: (r) => r._measurement == "{measurement}" and r._field == "{field}"{extra}) '
            f'|> group() |> count()')
    return sum(int(rec.get_value()) for table in query_api.query(flux) for rec in table.records)


def fetch(query_api, measurement: str, fields: list[str], start, stop, extra: str = "") -> pd.DataFrame:
    """One row per (time, zone) with the wanted integer fields as columns."""
    cond = " or ".join(f'r._field == "{f}"' for f in fields)
    flux = (f'from(bucket: "{common.INFLUX_BUCKET}") |> range(start: {utc(start)}, stop: {utc(stop)}) '
            f'|> filter(fn: (r) => r._measurement == "{measurement}" and ({cond}){extra}) '
            f'|> keep(columns: ["_time", "zone", "_field", "_value"])')
    rows = [(rec.get_time(), rec.values.get("zone"), rec.get_field(), rec.get_value())
            for table in query_api.query(flux) for rec in table.records]
    if not rows:
        return pd.DataFrame(columns=["_time", "zone", *fields])
    long = pd.DataFrame(rows, columns=["_time", "zone", "field", "value"])
    wide = long.pivot_table(index=["_time", "zone"], columns="field", values="value", aggfunc="last").reset_index()
    return wide.reindex(columns=["_time", "zone", *fields])


def wait_until_stored(query_api, phase: Phase, timeout: float) -> None:
    """Wait until Node-RED has stored the phase and the scorer has stopped writing."""
    start, stop = pd.Timestamp(phase.start), pd.Timestamp(phase.end)
    one_hour = pd.Timedelta(hours=1)
    deadline, last, stable_since = time.time() + timeout, (-1, -1), time.time()
    while time.time() < deadline:
        now = (count(query_api, "occupancy", "occupancy_rate", start, stop),
               count(query_api, "forecast", "p50", start + one_hour, stop + one_hour, ' and r.horizon == "1h"'))
        if now != last:
            last, stable_since = now, time.time()
        elif now[0] >= phase.sent and time.time() - stable_since >= 10:
            break
        elif time.time() - stable_since >= 45:      # nothing is moving any more
            break
        time.sleep(1.5)
    print(f"    stored {last[0]:,} of {phase.sent:,} readings, {last[1]:,} forecasts", flush=True)


# ----------------------------------------------------------------------------- sending
def send_phase(producer, topic: str, slots: pd.DataFrame, phase: Phase, seq: int) -> int:
    """Send one phase. Messages are built first so the timing measures the pipeline."""
    by_slot = [[to_message(row, 0) for _, row in group.iterrows()]
               for _, group in slots.groupby("timestamp", sort=True)]
    interval = SLOT_SECONDS / phase.speed if phase.speed else 0.0
    failures: list[str] = []

    def on_delivery(err, _msg):
        if err is not None:
            failures.append(str(err))

    started = time.time()
    phase.send_started_ms = int(started * 1000)
    for k, messages in enumerate(by_slot):
        pause = started + k * interval - time.time()
        if pause > 0:
            time.sleep(pause)
        for msg in messages:
            seq += 1
            msg["seq"], msg["sent_at_ms"] = seq, int(time.time() * 1000)
            payload = json.dumps(msg)
            while True:
                try:
                    producer.produce(topic, key=msg["zone"], value=payload, on_delivery=on_delivery)
                    break
                except BufferError:              # local queue full: let it drain
                    producer.poll(0.05)
            phase.sent += 1
        if interval >= 0.05:
            producer.flush(10)
        else:
            producer.poll(0)
    producer.flush(60)
    phase.send_finished_ms = int(time.time() * 1000)
    phase.failures = len(failures)
    return seq


# ----------------------------------------------------------------------------- metrics
def summarise(phase: Phase, path: str, sent_ms: pd.Series, done_ms: pd.Series) -> dict:
    """Throughput and latency of one phase on one path. Times are wall-clock milliseconds."""
    row = {"phase": phase.name, "speed": phase.label, "path": path, "sent": phase.sent, "arrived": int(len(sent_ms))}
    send_seconds = max((phase.send_finished_ms - phase.send_started_ms) / 1000, 1e-3)
    row["target_msg_per_s"] = None if phase.speed is None else round(15 * phase.speed / SLOT_SECONDS, 2)
    row["sent_msg_per_s"] = round(phase.sent / send_seconds, 1)
    if len(sent_ms) == 0:
        return {**row, "arrived_msg_per_s": 0.0, "kept_up": "no data"}
    order = np.argsort(sent_ms.to_numpy(), kind="stable")
    sent, done = sent_ms.to_numpy()[order].astype(float), done_ms.to_numpy()[order].astype(float)
    latency = done - sent
    wall = max((done.max() - phase.send_started_ms) / 1000, 1e-3)
    fifth = max(len(latency) // 5, 1)
    growth = float(np.median(latency[-fifth:]) - np.median(latency[:fifth]))
    complete = len(sent) >= phase.sent
    row.update({
        "arrived_msg_per_s": round(len(sent) / wall, 1),
        "latency_mean_ms": round(float(latency.mean()), 1),
        "latency_p50_ms": round(float(np.percentile(latency, 50)), 1),
        "latency_p95_ms": round(float(np.percentile(latency, 95)), 1),
        "latency_max_ms": round(float(latency.max()), 1),
        "latency_growth_ms": round(growth, 1),
        "finished_after_send_s": round(max(done.max() - phase.send_finished_ms, 0) / 1000, 2),
        "kept_up": "yes" if complete and growth < 1000 else "no",
    })
    return row


def measure(query_api, phases: list[Phase], first_slot: pd.Timestamp) -> pd.DataFrame:
    rows, one_hour = [], pd.Timedelta(hours=1)
    first_forecast = first_slot + pd.Timedelta(days=7)      # lag_1w needs a week of history
    for p in phases:
        start, stop = pd.Timestamp(p.start), pd.Timestamp(p.end)
        occ = fetch(query_api, "occupancy", ["sent_at_ms", "nodered_at_ms"], start, stop).dropna()
        rows.append(summarise(p, "reading stored (Node-RED)", occ["sent_at_ms"], occ["nodered_at_ms"]))
        fc = fetch(query_api, "forecast", ["scored_at_ms", "latency_ms"], start + one_hour, stop + one_hour,
                   ' and r.horizon == "1h"').dropna()
        expected = Phase(**{**asdict(p), "sent": int(15 * max((stop.tz_localize(common.TZ) - max(
            start.tz_localize(common.TZ), first_forecast)) / pd.Timedelta(minutes=15), 0))})
        rows.append(summarise(expected, "forecast written (scorer)",
                              fc["scored_at_ms"] - fc["latency_ms"], fc["scored_at_ms"]))
    return pd.DataFrame(rows)


# ----------------------------------------------------------------------------- outputs
def fmt(v, digits=0) -> str:
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "-"
    return f"{v:,.{digits}f}" if isinstance(v, (int, float, np.integer, np.floating)) else str(v)


def table(rows: list[list[str]], header: list[str]) -> str:
    return "\n".join(["| " + " | ".join(header) + " |", "|" + "---|" * len(header),
                      *("| " + " | ".join(r) + " |" for r in rows)])


def write_summary(results: pd.DataFrame, run: dict) -> Path:
    lines = ["# Part 6: performance results", "",
             f"Run on {run['finished']}, {run['machine']}. {run['plan']} plan, {run['readings']:,} readings replayed.", ""]
    for path, title in [("reading stored (Node-RED)", "Producer -> Kafka -> Node-RED -> InfluxDB (measurement `occupancy`)"),
                        ("forecast written (scorer)", "Producer -> Kafka -> scorer -> InfluxDB (measurement `forecast`)")]:
        part = results[results.path == path]
        lines += [f"## {title}", "", table(
            [[r["speed"], fmt(r["target_msg_per_s"]), fmt(r["sent_msg_per_s"]), fmt(r["arrived_msg_per_s"]),
              fmt(r.get("latency_mean_ms")), fmt(r.get("latency_p95_ms")), fmt(r.get("latency_max_ms")), str(r["kept_up"])]
             for r in part.to_dict("records")],
            ["Speed", "Target msg/s", "Sent msg/s", "Arrived msg/s", "Mean latency (ms)", "p95 latency (ms)",
             "Slowest (ms)", "Kept up"]), ""]
    lines += ["Sent msg/s is what the producer achieved. Arrived msg/s counts messages in InfluxDB, divided by "
              "the time from the first send to the last arrival. Kept up = every message arrived and the median "
              "delay of the last fifth of the phase was less than 1 second above the first fifth.", ""]
    part1 = common.find_part1() / "csv_vs_parquet.csv"
    if part1.exists():
        cp = pd.read_csv(part1)
        lines += ["## Storage format (Part 1): CSV vs Parquet", "", table(
            [[f"{r.percent:g}%", fmt(r.rows), fmt(r.csv_bytes / 1e6, 1), fmt(r.parquet_bytes / 1e6, 1),
              fmt(r.csv_seconds, 3), fmt(r.parquet_seconds, 3), fmt(r.csv_bytes / r.parquet_bytes, 1) + "x"]
             for r in cp.itertuples()],
            ["Share of slice", "Rows", "CSV (MB)", "Parquet (MB)", "CSV load (s)", "Parquet load (s)", "Size ratio"]), ""]
    out = RESULTS / "performance_summary.md"
    out.write_text("\n".join(lines), encoding="utf-8")
    return out


def write_charts(results: pd.DataFrame) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ink, muted, grid = "#191919", "#666666", "#e6e6e6"
    blue, orange, aqua = "#257de0", "#f47230", "#00b894"
    plt.rcParams.update({"font.size": 10, "axes.edgecolor": grid, "axes.labelcolor": muted, "text.color": ink,
                         "xtick.color": muted, "ytick.color": muted, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.grid": True, "grid.color": grid, "axes.axisbelow": True})
    node = results[results.path.str.startswith("reading")].reset_index(drop=True)
    score = results[results.path.str.startswith("forecast")].reset_index(drop=True)
    x, w = np.arange(len(node)), 0.27

    fig, ax = plt.subplots(figsize=(8, 4.2))
    series = [("Sent by the producer", node.sent_msg_per_s, blue), ("Stored by Node-RED", node.arrived_msg_per_s, orange),
              ("Scored (forecast written)", score.arrived_msg_per_s, aqua)]
    for i, (name, values, color) in enumerate(series):
        bars = ax.bar(x + (i - 1) * w, values.clip(lower=0.1), w - 0.03, label=name, color=color)
        ax.bar_label(bars, labels=[fmt(v) for v in values], fontsize=8, color=ink, padding=2)
    ax.set_yscale("log"); ax.set_xticks(x, node.speed); ax.grid(axis="x", visible=False)
    ax.set_xlabel("Replay speed (1x = one simulated hour per minute)"); ax.set_ylabel("Messages per second (log scale)")
    ax.set_title("Throughput by replay speed", loc="left", fontweight="bold")
    ax.legend(frameon=False, ncols=3, loc="upper left", bbox_to_anchor=(0, -0.2), fontsize=9)
    fig.tight_layout(); fig.savefig(RESULTS / "throughput.png", dpi=200); plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.4), sharey=True)
    for ax, part, title in [(axes[0], node, "Reading stored (Node-RED)"), (axes[1], score, "Forecast written (scorer)")]:
        if "latency_mean_ms" not in part or part.latency_mean_ms.isna().all():
            ax.set_title(title + ": no data", loc="left"); continue
        for i, (name, col, color) in enumerate([("Mean", "latency_mean_ms", blue), ("p95", "latency_p95_ms", orange)]):
            bars = ax.bar(x + (i - 0.5) * 0.38, part[col].clip(lower=1), 0.35, label=name, color=color)
            ax.bar_label(bars, labels=[fmt(v) for v in part[col]], fontsize=8, color=ink, padding=2)
        ax.set_yscale("log"); ax.set_xticks(x, part.speed); ax.grid(axis="x", visible=False)
        ax.set_title(title, loc="left", fontweight="bold"); ax.set_xlabel("Replay speed")
    axes[0].set_ylabel("Latency in ms (log scale)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, ncols=2, loc="lower left", bbox_to_anchor=(0.01, 0), fontsize=9)
    fig.suptitle("Latency from producer send to InfluxDB write", x=0.01, ha="left", fontweight="bold")
    fig.tight_layout(rect=(0, 0.06, 1, 1)); fig.savefig(RESULTS / "latency.png", dpi=200); plt.close(fig)


# ----------------------------------------------------------------------------- main
def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quick", action="store_true", help="shorter phases, about 5 minutes")
    ap.add_argument("--bootstrap", default=common.KAFKA_BOOTSTRAP)
    ap.add_argument("--topic", default=common.KAFKA_TOPIC)
    ap.add_argument("--influx-url", default=common.INFLUX_URL)
    ap.add_argument("--drain-timeout", type=float, default=900, help="max seconds to wait after each phase")
    ap.add_argument("--report-only", action="store_true",
                    help="send nothing: rebuild the tables and charts from results/benchmark_run.json")
    args = ap.parse_args()
    RESULTS.mkdir(exist_ok=True)
    run_file = RESULTS / "benchmark_run.json"

    client = common.influx_client(args.influx_url)
    query_api = client.query_api()
    if not client.ping():
        raise SystemExit(f"InfluxDB is not reachable at {args.influx_url}. Start the stack: docker compose up -d (in Part4)")

    if args.report_only:
        run = json.loads(run_file.read_text())
        phases = [Phase(**p) for p in run["phases"]]
    else:
        phases = [Phase(*p) for p in (QUICK if args.quick else FULL)]
        if count(query_api, "occupancy", "occupancy_rate", phases[0].start, phases[-1].end) > 0:
            raise SystemExit("InfluxDB already holds readings for this period, so Node-RED and the scorer would drop "
                             "the replay as duplicates.\nStart clean: in Part4 run `docker compose down -v` and "
                             "`docker compose up -d`, restart the scorer, then run this again.")
        from confluent_kafka import Producer

        parquet = common.find_part1() / "data/clean/occupancy_15min.parquet"
        ensure_topic(args.bootstrap, args.topic, 3)
        producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 5, "acks": "all"})
        seq, t0 = 0, time.time()
        for p in phases:
            slots = load_slots(parquet, p.start, p.end)
            pace = "no pauses" if p.speed is None else f"speed {p.speed:g} = {15 * p.speed / SLOT_SECONDS:g} msg/s"
            print(f"[{time.time() - t0:6.0f} s] {p.name}: {len(slots):,} readings, {p.start} to {p.end}, {pace}", flush=True)
            seq = send_phase(producer, args.topic, slots, p, seq)
            took = (p.send_finished_ms - p.send_started_ms) / 1000
            print(f"    sent in {took:,.1f} s ({p.sent / max(took, 1e-3):,.0f} msg/s), {p.failures} delivery failures", flush=True)
            wait_until_stored(query_api, p, args.drain_timeout)
        run = {"finished": time.strftime("%Y-%m-%d %H:%M"), "plan": "Quick" if args.quick else "Full",
               "machine": f"{platform.system()} {platform.machine()}, Python {platform.python_version()}",
               "readings": seq, "phases": [asdict(p) for p in phases]}
        run_file.write_text(json.dumps(run, indent=2))

    results = measure(query_api, phases, pd.Timestamp(phases[0].start).tz_localize(common.TZ))
    results.to_csv(RESULTS / "performance_results.csv", index=False)
    summary = write_summary(results, run)
    write_charts(results)
    client.close()
    print("\n" + summary.read_text(encoding="utf-8"))
    if (results[results.path.str.startswith("forecast")].arrived == 0).all():
        print("NOTE: no forecasts were found. Is scorer_with_recommendations.py running?")
    print(f"Saved: {RESULTS}")


if __name__ == "__main__":
    main()
