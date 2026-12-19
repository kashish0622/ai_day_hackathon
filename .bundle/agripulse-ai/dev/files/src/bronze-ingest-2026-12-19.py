"""AgriPulse AI - Bronze ingestion with Auto Loader (cloudFiles).

Incremental + idempotent: the Auto Loader checkpoint remembers which files were ingested, so a
re-run with no new files writes 0 rows. Everything lands as strings (no type loss); columns
that are not in the inferred schema (schema drift) go to _rescued_data.
"""
import argparse
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--catalog", required=True)
args = ap.parse_args()
C = args.catalog

spark = SparkSession.builder.getOrCreate()
ROOT = f"/Volumes/{C}/bronze/raw_landing"
CK = f"{ROOT}/_checkpoints"
RUN_ID = f"bronze-{datetime.now(timezone.utc):%Y%m%d%H%M%S}-{uuid.uuid4().hex[:6]}"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {C}.ops.run_log (run_id STRING, step STRING, target STRING,
    status STRING, rows_in BIGINT, rows_out BIGINT, error_class STRING, retry_count INT,
    started_ts TIMESTAMP, ended_ts TIMESTAMP, batch_id STRING)""")

SOURCES = [("orders", "csv", "orders_raw"), ("farm_ops", "csv", "farm_ops_raw"),
           ("sensor", "json", "sensor_events_raw"), ("telemetry", "csv", "pipeline_runs_raw")]


def log(target, status, n, started, err=""):
    spark.createDataFrame([(RUN_ID, "bronze_ingest", target, status, n, n, err, 0, started,
                            datetime.now(timezone.utc), RUN_ID)],
                          "run_id string, step string, target string, status string, rows_in long, "
                          "rows_out long, error_class string, retry_count int, started_ts timestamp, "
                          "ended_ts timestamp, batch_id string") \
        .write.mode("append").saveAsTable(f"{C}.ops.run_log")


for ds, fmt, table in SOURCES:
    started = datetime.now(timezone.utc)
    try:
        r = (spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", fmt)
             .option("cloudFiles.schemaLocation", f"{CK}/{ds}/schema")
             .option("cloudFiles.inferColumnTypes", "false")
             .option("cloudFiles.schemaEvolutionMode", "rescue"))
        if fmt == "csv":
            r = r.option("header", "true")
        df = (r.load(f"{ROOT}/{ds}")
              .withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit(RUN_ID)))
        q = (df.writeStream.option("checkpointLocation", f"{CK}/{ds}/ckpt")
             .option("mergeSchema", "true")
             .trigger(availableNow=True).toTable(f"{C}.bronze.{table}"))
        q.awaitTermination()
        # numInputRows is not reported over Spark Connect; count what this run wrote instead.
        n = spark.table(f"{C}.bronze.{table}").filter(F.col("_batch_id") == RUN_ID).count()
        log(table, "SUCCESS", n, started)
        print(f"{table}: {n} new rows")
    except Exception as e:  # noqa: BLE001
        log(table, "FAILED", 0, started, type(e).__name__)
        raise
