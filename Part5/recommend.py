"""Part 5: turn occupancy forecasts into advice for drivers (the prescriptive part).

Two methods, both run every time a new set of forecasts arrives:

1. Rule-based alert (template text, the "automated insights" idea from Lecture 5)
   If a zone's P50 forecast for 1 hour ahead is at or above FULL (90%), estimate when it
   crosses FULL by drawing a straight line from occupancy now to the 1-hour forecast, and
   suggest the nearest zone whose 1-hour P50 is below SPARE (70%).

2. Linear program (PuLP, as in Lab 3): send the drivers expected in the next hour to zones
   with free space, at the lowest total walking time.
       x[i, j] = drivers who wanted zone i and are sent to zone j   (x[i, i] = park where planned)
       u[i]    = drivers from zone i we cannot place anywhere
       minimise   sum_ij walk[i, j] * x[i, j]  +  PENALTY * sum_i u[i]
       subject to sum_j x[i, j] + u[i]  = demand[i]      every expected driver is handled
                  sum_i x[i, j]        <= free[j]        no zone gets more cars than free bays
                  x, u >= 0
   free[j] = capacity[j] * (1 - P90 forecast) rounded down: the cautious free-space estimate.
   This is a transportation problem, so the LP solution is already whole numbers of drivers.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import pulp

HERE = Path(__file__).resolve().parent
FULL, SPARE = 0.90, 0.70
PENALTY = 1000          # cost of a driver we cannot place (much worse than any walk)


@dataclass
class Inputs:
    walk: pd.DataFrame          # index from_zone, columns to_zone, minutes
    arrivals: pd.DataFrame      # zone, day_type, hour, expected_arrivals
    capacity: dict[str, int]


def load_inputs(folder: Path = HERE) -> Inputs:
    walk = pd.read_csv(folder / "walk_minutes.csv").pivot(index="from_zone", columns="to_zone", values="minutes")
    arrivals = pd.read_csv(folder / "arrival_profile.csv")
    cap = pd.read_csv(folder / "zone_capacity.csv")
    return Inputs(walk, arrivals, dict(zip(cap["zone"], cap["capacity"].astype(int))))


def _expected_arrivals(inp: Inputs, when: pd.Timestamp, zone: str) -> float:
    day_type = "weekend" if when.dayofweek >= 5 else "weekday"
    row = inp.arrivals[(inp.arrivals.zone == zone) & (inp.arrivals.day_type == day_type)
                       & (inp.arrivals.hour == when.hour)]
    return float(row["expected_arrivals"].iloc[0]) if len(row) else 0.0


def snapshot(forecasts: pd.DataFrame, current: dict[str, float], inp: Inputs) -> pd.DataFrame:
    """One row per zone for one forecast time: occupancy now, 1-hour P50/P90, demand, free bays."""
    f1 = forecasts[forecasts["horizon"] == "1h"].set_index("zone")
    when = f1["timestamp"].iloc[0]
    rows = []
    for zone in f1.index:
        cap = inp.capacity[zone]
        p90 = float(f1.at[zone, "p90"])
        rows.append({
            "timestamp": when, "zone": zone, "capacity": cap,
            "now": float(current[zone]), "p50_1h": float(f1.at[zone, "p50"]), "p90_1h": p90,
            "free_safe": max(0, math.floor(cap * (1 - p90))),
            "demand": round(_expected_arrivals(inp, when, zone)),
        })
    return pd.DataFrame(rows)


def rule_alerts(snap: pd.DataFrame, inp: Inputs) -> pd.DataFrame:
    """Rule-based alert and suggestion for each zone."""
    out = []
    p50 = dict(zip(snap.zone, snap.p50_1h))
    for r in snap.itertuples():
        minutes = None
        if r.now >= FULL:
            minutes = 0
        elif r.p50_1h >= FULL:
            minutes = int(5 * round(60 * (FULL - r.now) / (r.p50_1h - r.now) / 5))
        suggested, walk = "", None
        if minutes is not None:
            options = [(inp.walk.at[r.zone, z], z) for z in p50 if z != r.zone and p50[z] < SPARE]
            if options:
                walk, suggested = min(options)
        if minutes is None:
            text = ""
        elif suggested:
            when_txt = "is almost full now" if minutes == 0 else f"will be full in about {minutes} minutes"
            text = f"{r.zone} {when_txt}, try {suggested} ({walk:.0f} min walk)."
        else:
            text = f"{r.zone} will be full in about {minutes} minutes. No nearby zone is below {SPARE:.0%}."
        out.append({"zone": r.zone, "minutes_to_full": -1 if minutes is None else minutes,
                    "alert": text, "suggested_zone": suggested,
                    "suggested_walk_min": -1.0 if walk is None else float(walk)})
    return pd.DataFrame(out)


if int(pulp.__version__.split(".")[0]) >= 3:
    raise ImportError(f"PuLP {pulp.__version__} has a new API. Run: pip install 'pulp>=2.7,<3'")


def _solver():
    """CBC (bundled with PuLP 2.x, as in Lab 3); HiGHS if CBC cannot run on this computer."""
    available = pulp.listSolvers(onlyAvailable=True)
    if "PULP_CBC_CMD" in available:
        return pulp.PULP_CBC_CMD(msg=False)
    if "HiGHS" in available:
        return pulp.HiGHS(msg=False)
    raise RuntimeError("No LP solver found. Run: pip install highspy")


def allocate(snap: pd.DataFrame, inp: Inputs) -> tuple[pd.DataFrame, dict]:
    """Solve the LP. Returns the plan (from_zone, to_zone, drivers) and a summary."""
    zones = list(snap.zone)
    demand = dict(zip(snap.zone, snap.demand))
    free = dict(zip(snap.zone, snap.free_safe))
    prob = pulp.LpProblem("parking_allocation", pulp.LpMinimize)
    x = pulp.LpVariable.dicts("x", [(i, j) for i in zones for j in zones], lowBound=0)
    u = pulp.LpVariable.dicts("u", zones, lowBound=0)
    prob += (pulp.lpSum(inp.walk.at[i, j] * x[i, j] for i in zones for j in zones)
             + PENALTY * pulp.lpSum(u[i] for i in zones))
    for i in zones:
        prob += pulp.lpSum(x[i, j] for j in zones) + u[i] == demand[i], f"handle_{i}"
    for j in zones:
        prob += pulp.lpSum(x[i, j] for i in zones) <= free[j], f"space_{j}"
    prob.solve(_solver())
    plan = pd.DataFrame([{"from_zone": i, "to_zone": j, "drivers": round(x[i, j].value() or 0)}
                         for i in zones for j in zones])
    plan = plan[plan.drivers > 0].reset_index(drop=True)
    moved = plan[plan.from_zone != plan.to_zone]
    summary = {
        "status": pulp.LpStatus[prob.status],
        "drivers_expected": int(sum(demand.values())),
        "free_safe_total": int(sum(free.values())),
        "redirected": int(moved.drivers.sum()),
        "unplaced": int(round(sum(u[i].value() or 0 for i in zones))),
        "total_walk_min": round(float(sum(inp.walk.at[r.from_zone, r.to_zone] * r.drivers
                                          for r in moved.itertuples())), 1),
    }
    return plan, summary


def recommend(forecasts: pd.DataFrame, current: dict[str, float], inp: Inputs):
    """Everything for one forecast time: per-zone table and the summary."""
    snap = snapshot(forecasts, current, inp)
    alerts = rule_alerts(snap, inp)
    plan, summary = allocate(snap, inp)
    per_zone = snap.merge(alerts, on="zone")
    stay = plan[plan.from_zone == plan.to_zone].set_index("from_zone")["drivers"]
    moved = plan[plan.from_zone != plan.to_zone]
    per_zone["lp_stay"] = per_zone.zone.map(stay).fillna(0).astype(int)
    per_zone["lp_redirected"] = per_zone.zone.map(moved.groupby("from_zone").drivers.sum()).fillna(0).astype(int)
    per_zone["lp_received"] = per_zone.zone.map(moved.groupby("to_zone").drivers.sum()).fillna(0).astype(int)
    plan_text = {z: ", ".join(f"{t}: {d}" for t, d in zip(g.to_zone, g.drivers))
                 for z, g in moved.groupby("from_zone")}
    per_zone["lp_plan"] = [plan_text.get(z, "") for z in per_zone.zone]
    return per_zone, plan, summary


def influx_points(per_zone: pd.DataFrame, summary: dict):
    """InfluxDB points: measurement `recommendation` (one per zone) and `recommendation_summary`."""
    from influxdb_client import Point, WritePrecision

    t = int(per_zone["timestamp"].iloc[0].timestamp() * 1000)
    for r in per_zone.itertuples():
        yield (Point("recommendation").tag("zone", r.zone)
               .field("alert", r.alert).field("suggested_zone", r.suggested_zone)
               .field("minutes_to_full", int(r.minutes_to_full))
               .field("suggested_walk_min", float(r.suggested_walk_min))
               .field("p50_1h", float(r.p50_1h)).field("p90_1h", float(r.p90_1h))
               .field("free_safe", int(r.free_safe)).field("demand", int(r.demand))
               .field("lp_stay", int(r.lp_stay)).field("lp_redirected", int(r.lp_redirected))
               .field("lp_received", int(r.lp_received)).field("lp_plan", r.lp_plan)
               .time(t, WritePrecision.MS))
    p = Point("recommendation_summary").tag("status", summary["status"])
    for k, v in summary.items():
        if k != "status":
            p = p.field(k, float(v))
    yield p.time(t, WritePrecision.MS)
