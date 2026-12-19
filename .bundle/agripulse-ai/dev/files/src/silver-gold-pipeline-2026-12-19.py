"""AgriPulse AI - Bronze -> Silver -> Gold.

* Incremental: only bronze rows with _ingest_ts > the stored watermark are read.
* Idempotent: silver/quarantine are written with MERGE on business keys, gold is a
  deterministic rebuild from silver, so re-running (or --reprocess true) never
  changes the result.
* Data quality: invalid rows go to silver.quarantine with a reason code.
* Audit: every step is appended to ops.run_log; a run summary goes to ops.audit_history.
"""
import argparse
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, Window

ap = argparse.ArgumentParser()
ap.add_argument("--catalog", required=True)
ap.add_argument("--reprocess", default="false")
args = ap.parse_args()
C = args.catalog
REPROCESS = args.reprocess.lower() == "true"

spark = SparkSession.builder.getOrCreate()
RUN_ID = f"silver-gold-{datetime.now(timezone.utc):%Y%m%d%H%M%S}-{uuid.uuid4().hex[:6]}"
BATCH_ID = RUN_ID
RUN_LOG_COLS = ["run_id", "step", "target", "status", "rows_in", "rows_out",
                "error_class", "retry_count", "started_ts", "ended_ts", "batch_id"]


def t(name):
    return f"{C}.{name}"


# ---------------------------------------------------------------- ops tables
spark.sql(f"""CREATE TABLE IF NOT EXISTS {t('ops.watermarks')} (
    target STRING, last_ingest_ts TIMESTAMP, updated_ts TIMESTAMP)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {t('ops.audit_history')} (
    run_id STRING, event_ts TIMESTAMP, actor STRING, action STRING, detail STRING)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {t('silver.quarantine')} (
    dataset STRING, record_hash STRING, reason STRING, raw_record STRING,
    source_file STRING, batch_id STRING, ingest_ts TIMESTAMP, quarantined_ts TIMESTAMP)""")


def log_step(step, target, status, rows_in, rows_out, started, error=""):
    row = [(RUN_ID, step, target, status, int(rows_in), int(rows_out), error, 0,
            started, datetime.now(timezone.utc), BATCH_ID)]
    schema = ("run_id string, step string, target string, status string, rows_in long, "
              "rows_out long, error_class string, retry_count int, started_ts timestamp, "
              "ended_ts timestamp, batch_id string")
    spark.createDataFrame(row, schema).select(*RUN_LOG_COLS).write.mode("append") \
        .saveAsTable(t("ops.run_log"))


def get_watermark(target):
    if REPROCESS:
        return "1970-01-01 00:00:00"
    r = spark.sql(f"SELECT max(last_ingest_ts) w FROM {t('ops.watermarks')} "
                  f"WHERE target = '{target}'").first()
    return str(r.w) if r and r.w else "1970-01-01 00:00:00"


def set_watermark(target, ts):
    if ts is None:
        return
    spark.sql(f"DELETE FROM {t('ops.watermarks')} WHERE target = '{target}'")
    spark.createDataFrame([(target, ts, datetime.now(timezone.utc))],
                          "target string, last_ingest_ts timestamp, updated_ts timestamp") \
        .write.mode("append").saveAsTable(t("ops.watermarks"))


# ------------------------------------------------------------ dataset config
DATASETS = {
    "orders": dict(
        bronze="bronze.orders_raw", silver="silver.orders", keys=["order_id"],
        raw_cols=["order_id", "partner_id", "farm_id", "crop", "qty_kg", "unit_price",
                  "freight_cost", "order_ts", "status", "delivery_priority"],
        typed=["nullif(trim(order_id),'') AS order_id", "partner_id", "farm_id",
               "lower(trim(crop)) AS crop", "try_cast(qty_kg AS double) AS qty_kg",
               "try_cast(unit_price AS double) AS unit_price",
               "try_cast(freight_cost AS double) AS freight_cost",
               "try_to_timestamp(order_ts) AS order_ts", "upper(trim(status)) AS status",
               "nullif(trim(delivery_priority),'') AS delivery_priority"],
        reason="""CASE WHEN order_id IS NULL THEN 'MISSING_ORDER_ID'
                       WHEN qty_kg IS NULL OR qty_kg <= 0 THEN 'INVALID_QTY'
                       WHEN unit_price IS NULL OR unit_price <= 0 THEN 'INVALID_PRICE'
                       WHEN order_ts IS NULL THEN 'INVALID_TIMESTAMP'
                       WHEN status NOT IN ('NEW','SHIPPED','DELIVERED') THEN 'INVALID_STATUS'
                  END"""),
    "farm_ops": dict(
        bronze="bronze.farm_ops_raw", silver="silver.farm_ops",
        keys=["field_id", "op_date", "op_type"],
        raw_cols=["field_id", "farm_id", "op_date", "op_type", "water_litres",
                  "labour_hours", "input_cost", "machine_hours"],
        typed=["nullif(trim(field_id),'') AS field_id", "farm_id",
               "try_to_date(op_date) AS op_date", "lower(trim(op_type)) AS op_type",
               "try_cast(water_litres AS double) AS water_litres",
               "try_cast(labour_hours AS double) AS labour_hours",
               "try_cast(input_cost AS double) AS input_cost",
               "try_cast(machine_hours AS double) AS machine_hours"],
        reason="""CASE WHEN field_id IS NULL THEN 'MISSING_FIELD_ID'
                       WHEN op_date IS NULL THEN 'INVALID_DATE'
                       WHEN water_litres IS NULL OR water_litres < 0 THEN 'INVALID_WATER'
                       WHEN input_cost IS NULL OR input_cost < 0 THEN 'INVALID_COST'
                       WHEN labour_hours IS NULL OR labour_hours < 0 THEN 'INVALID_LABOUR'
                  END"""),
    "sensor_events": dict(
        bronze="bronze.sensor_events_raw", silver="silver.sensor_events",
        keys=["sensor_id", "event_ts", "metric"],
        raw_cols=["event_ts", "farm_id", "metric", "sensor_id", "unit", "value"],
        typed=["nullif(trim(sensor_id),'') AS sensor_id", "farm_id",
               "lower(trim(metric)) AS metric", "unit",
               "try_to_timestamp(event_ts) AS event_ts", "try_cast(value AS double) AS value"],
        reason="""CASE WHEN sensor_id IS NULL THEN 'MISSING_SENSOR_ID'
                       WHEN event_ts IS NULL THEN 'INVALID_TIMESTAMP'
                       WHEN value IS NULL THEN 'INVALID_VALUE'
                       WHEN metric = 'soil_moisture' AND (value < 0 OR value > 100)
                            THEN 'OUT_OF_RANGE'
                  END"""),
    "pipeline_runs": dict(
        bronze="bronze.pipeline_runs_raw", silver="silver.pipeline_runs", keys=["run_id"],
        raw_cols=["pipeline_name", "run_id", "start_ts", "end_ts", "duration_sec", "dbus",
                  "cost_usd", "rows_read", "rows_written", "retries", "status", "error_class"],
        typed=["pipeline_name", "nullif(trim(run_id),'') AS run_id",
               "try_to_timestamp(start_ts) AS start_ts", "try_to_timestamp(end_ts) AS end_ts",
               "try_cast(duration_sec AS int) AS duration_sec", "try_cast(dbus AS double) AS dbus",
               "try_cast(cost_usd AS double) AS cost_usd", "try_cast(rows_read AS bigint) AS rows_read",
               "try_cast(rows_written AS bigint) AS rows_written", "try_cast(retries AS int) AS retries",
               "upper(status) AS status", "nullif(error_class,'') AS error_class"],
        reason="""CASE WHEN run_id IS NULL THEN 'MISSING_RUN_ID'
                       WHEN start_ts IS NULL THEN 'INVALID_TIMESTAMP'
                       WHEN duration_sec < 0 OR rows_read < 0 OR rows_written < 0
                            THEN 'NEGATIVE_METRIC'
                  END"""),
}


def process(name, cfg):
    started = datetime.now(timezone.utc)
    try:
        wm = get_watermark(cfg["bronze"])
        src = spark.table(t(cfg["bronze"])).filter(F.col("_ingest_ts") > F.lit(wm).cast("timestamp"))
        src = src.withColumn("_raw", F.to_json(F.struct(*[F.col(c) for c in cfg["raw_cols"]])))
        typed = src.selectExpr(*cfg["typed"], "_ingest_ts", "_source_file", "_batch_id", "_raw") \
            .withColumn("_reason", F.expr(cfg["reason"]))
        typed.createOrReplaceTempView(f"typed_{name}")

        stats = spark.sql(f"""SELECT count(*) n, max(_ingest_ts) mx,
            sum(CASE WHEN _reason IS NULL THEN 1 ELSE 0 END) good,
            sum(CASE WHEN _reason IS NOT NULL THEN 1 ELSE 0 END) bad
            FROM typed_{name}""").first()
        rows_in, mx = stats.n, stats.mx
        if rows_in == 0:
            log_step("silver_merge", cfg["silver"], "SUCCESS", 0, 0, started)
            return dict(dataset=name, rows_in=0, good=0, deduped=0, quarantined=0)

        # ---- good rows: dedup on business key (latest ingest wins), then MERGE
        cols = [c.split(" AS ")[-1].strip() for c in cfg["typed"]]
        w = Window.partitionBy(*cfg["keys"]).orderBy(F.col("_ingest_ts").desc(), F.col("_source_file").desc())
        good = (spark.table(f"typed_{name}").filter("_reason IS NULL")
                .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
                .select(*cols, "_ingest_ts", "_source_file", "_batch_id"))
        silver = t(cfg["silver"])
        if not spark.catalog.tableExists(silver):
            good.limit(0).write.format("delta").saveAsTable(silver)
        good.createOrReplaceTempView(f"good_{name}")
        on = " AND ".join(f"t.{k} <=> s.{k}" for k in cfg["keys"])
        # Normal run: only newer data overwrites. Reprocess (recovery): bronze is the source of truth,
        # so matched rows are overwritten too - this repairs rows altered in place in silver.
        cond = "" if REPROCESS else "AND s._ingest_ts > t._ingest_ts"
        spark.sql(f"""MERGE INTO {silver} t USING good_{name} s ON {on}
            WHEN MATCHED {cond} THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")
        deduped = spark.table(f"good_{name}").count()

        # ---- bad rows: MERGE into quarantine (keyed on dataset + record hash)
        bad = (spark.table(f"typed_{name}").filter("_reason IS NOT NULL")
               .select(F.lit(name).alias("dataset"),
                       F.sha2(F.concat_ws("|", F.lit(name), F.col("_raw"), F.col("_source_file")), 256).alias("record_hash"),
                       F.col("_reason").alias("reason"), F.col("_raw").alias("raw_record"),
                       F.col("_source_file").alias("source_file"), F.col("_batch_id").alias("batch_id"),
                       F.col("_ingest_ts").alias("ingest_ts"),
                       F.current_timestamp().alias("quarantined_ts"))
               .dropDuplicates(["dataset", "record_hash"]))
        bad.createOrReplaceTempView(f"bad_{name}")
        spark.sql(f"""MERGE INTO {t('silver.quarantine')} t USING bad_{name} s
            ON t.dataset = s.dataset AND t.record_hash = s.record_hash
            WHEN NOT MATCHED THEN INSERT *""")

        set_watermark(cfg["bronze"], mx)
        log_step("silver_merge", cfg["silver"], "SUCCESS", rows_in, deduped, started)
        log_step("quarantine", "silver.quarantine", "SUCCESS", rows_in, stats.bad, started)
        return dict(dataset=name, rows_in=rows_in, good=stats.good, deduped=deduped,
                    duplicates_dropped=stats.good - deduped, quarantined=stats.bad)
    except Exception as e:  # noqa: BLE001
        log_step("silver_merge", cfg["silver"], "FAILED", 0, 0, started, type(e).__name__)
        raise


# ---------------------------------------------------------------------- gold
GOLD = {
    "gold.farm_daily_kpis": """
        SELECT farm_id, op_date, count(*) AS operations, sum(water_litres) AS water_litres,
               sum(labour_hours) AS labour_hours, sum(input_cost) AS input_cost,
               sum(machine_hours) AS machine_hours
        FROM {c}.silver.farm_ops GROUP BY farm_id, op_date""",
    "gold.orders_daily": """
        SELECT CAST(order_ts AS DATE) AS order_date, crop, count(*) AS orders,
               sum(qty_kg) AS qty_kg, sum(qty_kg*unit_price) AS revenue,
               sum(freight_cost) AS freight_cost, avg(unit_price) AS avg_unit_price
        FROM {c}.silver.orders GROUP BY CAST(order_ts AS DATE), crop""",
    "gold.sensor_daily": """
        SELECT farm_id, metric, CAST(event_ts AS DATE) AS event_date, count(*) AS readings,
               avg(value) AS avg_value, min(value) AS min_value, max(value) AS max_value
        FROM {c}.silver.sensor_events GROUP BY farm_id, metric, CAST(event_ts AS DATE)""",
    "gold.pipeline_workload_daily": """
        SELECT pipeline_name, CAST(start_ts AS DATE) AS run_date, count(*) AS runs,
               sum(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_runs,
               avg(duration_sec) AS avg_duration_sec, sum(cost_usd) AS cost_usd,
               sum(dbus) AS dbus, sum(retries) AS retries, sum(rows_written) AS rows_written
        FROM {c}.silver.pipeline_runs GROUP BY pipeline_name, CAST(start_ts AS DATE)""",
    "gold.data_quality_summary": """
        SELECT dataset, reason, count(*) AS quarantined_rows, max(quarantined_ts) AS last_seen
        FROM {c}.silver.quarantine GROUP BY dataset, reason""",
}


def build_gold():
    for tbl, sql in GOLD.items():
        started = datetime.now(timezone.utc)
        spark.sql(f"CREATE OR REPLACE TABLE {t(tbl)} AS " + sql.format(c=C))
        n = spark.table(t(tbl)).count()
        log_step("gold_build", tbl, "SUCCESS", n, n, started)


# ---------------------------------------------------------------------- main
results = [process(n, c) for n, c in DATASETS.items()]
build_gold()

actor = spark.sql("SELECT current_user()").first()[0]
import json
spark.createDataFrame(
    [(RUN_ID, datetime.now(timezone.utc), actor, "silver_gold_run",
      json.dumps({"reprocess": REPROCESS, "datasets": results}, default=str))],
    "run_id string, event_ts timestamp, actor string, action string, detail string"
).write.mode("append").saveAsTable(t("ops.audit_history"))

print(f"RUN_ID={RUN_ID}")
for r in results:
    print(r)
