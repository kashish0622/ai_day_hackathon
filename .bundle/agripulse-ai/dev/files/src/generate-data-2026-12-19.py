"""AgriPulse AI - seeded data generator + reproducible fault injection.

Creates schemas/volume if missing, writes landing files (CSV/JSON) into
/Volumes/<catalog>/bronze/raw_landing/<dataset>/, and records every injected fault in
ops.injected_issues (plus labelled workload anomalies in ops.anomaly_truth).

Same --seed + --batches => byte-identical files. Re-running overwrites the same files and
replaces their ops.injected_issues rows, so the process is idempotent.
"""
import argparse
import copy
import csv
import json
import os
import random
from datetime import date, datetime, time, timedelta

from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--catalog", required=True)
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--batches", default="1,2,3")
args = ap.parse_args()
C, SEED = args.catalog, args.seed
BATCHES = [int(b) for b in args.batches.split(",") if b.strip()]

spark = SparkSession.builder.getOrCreate()
for s in ("bronze", "silver", "gold", "ops"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {C}.{s}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {C}.bronze.raw_landing")
ROOT = f"/Volumes/{C}/bronze/raw_landing"

CROPS = ["wheat", "tomato", "rice", "soybean", "maize", "cotton"]
PRICE = {"wheat": 0.4, "tomato": 0.9, "rice": 0.55, "soybean": 0.6, "maize": 0.35, "cotton": 0.48}
issues = []  # (dataset, file, issue_type, n_rows)


def rng_for(*parts):
    return random.Random(f"{SEED}-" + "-".join(str(p) for p in parts))


def write_csv(path, rows, fields):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def window(n):
    start = date(2026, 12, 1) + timedelta(days=6 * (n - 1))
    return start, 6


def rand_ts(rng, start, days):
    return datetime.combine(start + timedelta(days=rng.randrange(days)), time(0)) + \
        timedelta(minutes=rng.randrange(1440))


def inject_dups(rng, base, history, n):
    pool = base + history
    return [copy.deepcopy(rng.choice(pool)) for _ in range(n)]


# ------------------------------------------------------------------- orders
ORDER_HIST = {}


def gen_orders(n):
    rng = rng_for("orders", n)
    start, days = window(n)
    base = []
    for i in range(400):
        crop = rng.choice(CROPS)
        qty = round(rng.uniform(200, 3000), 1)
        base.append(dict(
            order_id=f"ORD-{(n - 1) * 400 + i + 1:06d}", partner_id=f"P{rng.randint(1, 10):02d}",
            farm_id=f"F{rng.randint(1, 20):03d}", crop=crop, qty_kg=qty,
            unit_price=round(PRICE[crop] * rng.uniform(0.8, 1.3), 3),
            freight_cost=round(qty * rng.uniform(0.04, 0.09), 2),
            order_ts=rand_ts(rng, start, days).strftime("%Y-%m-%d %H:%M:%S"),
            status=rng.choice(["NEW", "SHIPPED", "DELIVERED"]),
            delivery_priority=rng.choice(["", "STD", "EXPRESS"])))
    fields = list(base[0].keys())
    fname = f"orders/orders_batch_{n:03d}.csv"
    if n == 3:  # late arrivals + schema drift (new column)
        for r in rng.sample(base, 20):
            r["order_ts"] = (datetime(2026, 11, 20) + timedelta(minutes=rng.randrange(11 * 1440))
                             ).strftime("%Y-%m-%d %H:%M:%S")
        issues.append(("orders", fname, "late_arrival", 20))
        for r in base:
            r["promo_code"] = rng.choice(["", "", "SPRING10"])
        fields.append("promo_code")
        issues.append(("orders", fname, "schema_new_column", 1))
    hist = ORDER_HIST.setdefault("rows", [])
    dups = inject_dups(rng, base[:200], hist[-300:], 15)
    for r in rng.sample(base, 12):
        k = rng.randrange(4)
        if k == 0: r["qty_kg"] = "abc"
        elif k == 1: r["unit_price"] = ""
        elif k == 2: r["order_ts"] = "31-31-2026"
        else: r["order_id"] = ""
    hist.extend(copy.deepcopy(base))
    rows = base + dups
    rng.shuffle(rows)
    write_csv(f"{ROOT}/{fname}", rows, fields)
    issues.append(("orders", fname, "duplicate", 15))
    issues.append(("orders", fname, "malformed", 12))


# ----------------------------------------------------------------- farm ops
def gen_farm_ops(n):
    rng = rng_for("farm_ops", n)
    start, days = window(n)
    seen, base = set(), []
    while len(base) < 200:
        fid, d, op = f"F{rng.randint(1, 30):03d}", start + timedelta(days=rng.randrange(days)), \
            rng.choice(["irrigate", "fertilise", "spray", "harvest", "plough"])
        if (fid, d, op) in seen:
            continue
        seen.add((fid, d, op))
        base.append(dict(field_id=fid, farm_id=f"FARM{rng.randint(1, 5)}", op_date=d.isoformat(),
                         op_type=op, water_litres=round(rng.uniform(2000, 20000), 1),
                         labour_hours=round(rng.uniform(5, 40), 1),
                         input_cost=round(rng.uniform(100, 2000), 2),
                         machine_hours=round(rng.uniform(1, 12), 1)))
    fname = f"farm_ops/farm_ops_batch_{n:03d}.csv"
    dups = inject_dups(rng, base, [], 8)
    for i, r in enumerate(rng.sample(base, 6)):
        if i % 3 == 0: r["water_litres"] = "NaN-x"
        elif i % 3 == 1: r["op_date"] = "bad-date"
        else: r["input_cost"] = "-5"
    rows = base + dups
    rng.shuffle(rows)
    write_csv(f"{ROOT}/{fname}", rows, list(base[0].keys()))
    issues.append(("farm_ops", fname, "duplicate", 8))
    issues.append(("farm_ops", fname, "malformed", 6))


# ------------------------------------------------------------------- sensor
SENSOR_METRICS = {"soil_moisture": ("pct", 10, 60), "irrigation_minutes": ("min", 0.5, 90),
                  "temperature": ("C", 12, 38)}


def gen_sensor(n):
    rng = rng_for("sensor", n)
    start, days = window(n)
    seen, base = set(), []

    def ev(ts_start, ts_days):
        while True:
            sid = f"S{rng.randint(1, 15):03d}"
            metric = list(SENSOR_METRICS)[int(sid[1:]) % 3]
            ts = rand_ts(rng, ts_start, ts_days).replace(second=0).strftime("%Y-%m-%dT%H:%M:%S")
            if (sid, ts, metric) in seen:
                continue
            seen.add((sid, ts, metric))
            unit, lo, hi = SENSOR_METRICS[metric]
            return dict(event_ts=ts, farm_id=f"FARM{rng.randint(1, 5)}", metric=metric, sensor_id=sid,
                        unit=unit, value=round(rng.uniform(lo, hi), 2))

    for _ in range(300):
        base.append(ev(start, days))
    fname = f"sensor/sensor_batch_{n:03d}.json"
    if n == 3:
        for _ in range(15):
            base.append(ev(date(2026, 11, 25), 5))
        issues.append(("sensor", fname, "late_arrival", 15))
    dups = inject_dups(rng, base, [], 10)
    moist = [r for r in base if r["metric"] == "soil_moisture"]
    for r in rng.sample(moist, 4):
        r["value"] = 140.0
    for r in rng.sample([r for r in base if r["value"] != 140.0], 4):
        r["value"] = "n/a"
    rows = base + dups
    rng.shuffle(rows)
    os.makedirs(os.path.dirname(f"{ROOT}/{fname}"), exist_ok=True)
    with open(f"{ROOT}/{fname}", "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    issues.append(("sensor", fname, "duplicate", 10))
    issues.append(("sensor", fname, "malformed", 8))


# ---------------------------------------------------------------- telemetry
PIPES = {"erp_orders_ingest": (1800, 45000), "farm_ops_ingest": (900, 12000),
         "sensor_stream_ingest": (1200, 30000), "silver_orders_merge": (600, 40000),
         "gold_cost_rollup": (400, 20000), "partner_feed_sync": (700, 8000)}
TRUTH = [("erp_orders_ingest", "20261125", "DUPLICATE_BATCH"), ("erp_orders_ingest", "20261127", "RETRY_STORM"),
         ("erp_orders_ingest", "20261203", "DUPLICATE_BATCH"), ("erp_orders_ingest", "20261204", "SMALL_FILES"),
         ("erp_orders_ingest", "20261218", "FULL_RELOAD"), ("farm_ops_ingest", "20261203", "RETRY_STORM"),
         ("farm_ops_ingest", "20261215", "SMALL_FILES"), ("sensor_stream_ingest", "20261126", "FULL_RELOAD"),
         ("silver_orders_merge", "20261203", "SMALL_FILES"), ("silver_orders_merge", "20261208", "RETRY_STORM"),
         ("silver_orders_merge", "20261217", "DUPLICATE_BATCH"), ("partner_feed_sync", "20261123", "FULL_RELOAD")]


def gen_telemetry():
    rng = rng_for("telemetry")
    truth = {(p, d): a for p, d, a in TRUTH}
    rows = []
    for p, (dur0, rows0) in PIPES.items():
        for k in range(30):
            d = date(2026, 11, 19) + timedelta(days=k)
            key = (p, d.strftime("%Y%m%d"))
            dur = dur0 * rng.uniform(0.85, 1.15)
            rin = int(rows0 * rng.uniform(0.9, 1.1))
            rout = int(rin * rng.uniform(0.96, 0.99))
            retries = rng.choice([0, 0, 0, 1])
            status, err = "SUCCESS", ""
            a = truth.get(key)
            if a == "RETRY_STORM": retries, dur = rng.randint(8, 14), dur * rng.uniform(1.6, 2.2)
            elif a == "DUPLICATE_BATCH": rout = int(rin * rng.uniform(1.9, 2.1))
            elif a == "SMALL_FILES": dur *= rng.uniform(3, 4.5)
            elif a == "FULL_RELOAD": rin, rout, dur = int(rin * rng.uniform(5, 8)), int(rin * rng.uniform(5, 8)), dur * rng.uniform(4, 6)
            elif rng.random() < 0.05:
                status, err, rout, dur = "FAILED", rng.choice(["TIMEOUT", "SCHEMA_MISMATCH", "OOM"]), 0, dur * 0.4
            st = datetime.combine(d, time(2, 0)) + timedelta(minutes=rng.randrange(30))
            dbus = round(dur / 900, 3)
            rows.append(dict(pipeline_name=p, run_id=f"run-{p}-{key[1]}", start_ts=st.strftime("%Y-%m-%d %H:%M:%S"),
                             end_ts=(st + timedelta(seconds=int(dur))).strftime("%Y-%m-%d %H:%M:%S"),
                             duration_sec=int(dur), dbus=dbus, cost_usd=round(dbus * 0.55, 4),
                             rows_read=rin, rows_written=rout, retries=retries, status=status, error_class=err))
    for r in rng.sample([r for r in rows if r["status"] == "SUCCESS" and
                         (r["pipeline_name"], r["run_id"][-8:]) not in truth], 2):
        r["duration_sec"] = -1
    fname = "telemetry/telemetry_batch_001.csv"
    write_csv(f"{ROOT}/{fname}", rows, list(rows[0].keys()))
    issues.append(("telemetry", fname, "malformed", 2))
    tr = [(f"run-{p}-{d}", p, a) for p, d, a in TRUTH]
    spark.createDataFrame(tr, "run_id string, pipeline_name string, anomaly_type string") \
        .write.mode("overwrite").saveAsTable(f"{C}.ops.anomaly_truth")


# --------------------------------------------------------------------- main
for n in BATCHES:
    gen_orders(n), gen_farm_ops(n), gen_sensor(n)
    if n == 1:
        gen_telemetry()

spark.sql(f"""CREATE TABLE IF NOT EXISTS {C}.ops.injected_issues
              (dataset STRING, file STRING, issue_type STRING, n_rows INT)""")
files = ",".join(f"'{f}'" for f in sorted({i[1] for i in issues}))
spark.sql(f"DELETE FROM {C}.ops.injected_issues WHERE file IN ({files})")
spark.createDataFrame(issues, "dataset string, file string, issue_type string, n_rows int") \
    .write.mode("append").saveAsTable(f"{C}.ops.injected_issues")
print(f"seed={SEED} batches={BATCHES} injected_issue_rows={len(issues)}")
for i in issues:
    print(i)
