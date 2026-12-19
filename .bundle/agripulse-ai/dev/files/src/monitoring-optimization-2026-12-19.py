"""AgriPulse AI - workload monitoring views + Delta optimisation with before/after evidence.

1. Monitoring: gold.pipeline_run_monitor / gold.pipeline_health_daily (views over ops.run_log).
2. Optimisation: liquid clustering + OPTIMIZE + ANALYZE on silver tables; records file count, size and
   median query time before/after in ops.optimization_log. Idempotent (re-runs just log another pass).
"""
import argparse
import statistics
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--catalog", required=True)
args = ap.parse_args()
C = args.catalog
spark = SparkSession.builder.getOrCreate()

# ------------------------------------------------------------- monitoring
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.pipeline_run_monitor AS
SELECT run_id, step, target, status, rows_in, rows_out,
       CASE WHEN step = 'quarantine' THEN NULL ELSE rows_in - rows_out END AS rows_dropped,
       error_class, retry_count, started_ts, ended_ts,
       CAST(unix_timestamp(ended_ts) - unix_timestamp(started_ts) AS INT) AS duration_sec, batch_id
FROM {C}.ops.run_log""")
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.pipeline_health_daily AS
SELECT CAST(started_ts AS DATE) AS run_date, step, count(*) AS step_runs,
       count_if(status <> 'SUCCESS') AS failed_steps, sum(rows_in) AS rows_in, sum(rows_out) AS rows_out,
       round(avg(unix_timestamp(ended_ts) - unix_timestamp(started_ts)), 1) AS avg_duration_sec
FROM {C}.ops.run_log GROUP BY CAST(started_ts AS DATE), step""")

# ------------------------------------------------------------ optimisation
spark.sql(f"""CREATE TABLE IF NOT EXISTS {C}.ops.optimization_log (
  pass_ts TIMESTAMP, table_name STRING, action STRING, cluster_by STRING,
  files_before INT, files_after INT, bytes_before BIGINT, bytes_after BIGINT,
  query_ms_before DOUBLE, query_ms_after DOUBLE)""")

# table -> (clustering columns, representative query)
TARGETS = {
    "silver.orders": ("order_ts", "SELECT crop, count(*), sum(qty_kg*unit_price) FROM {t} "
                                  "WHERE order_ts >= '2026-12-10' GROUP BY crop"),
    "silver.farm_ops": ("op_date", "SELECT farm_id, sum(water_litres) FROM {t} "
                                   "WHERE op_date >= '2026-12-10' GROUP BY farm_id"),
    "silver.sensor_events": ("event_ts", "SELECT metric, avg(value) FROM {t} "
                                         "WHERE event_ts >= '2026-12-10' GROUP BY metric"),
    "silver.pipeline_runs": ("pipeline_name, start_ts", "SELECT pipeline_name, avg(duration_sec) FROM {t} "
                                                         "WHERE start_ts >= '2026-12-01' GROUP BY pipeline_name"),
    "silver.quarantine": ("dataset", "SELECT dataset, reason, count(*) FROM {t} GROUP BY dataset, reason"),
}


def detail(tbl):
    r = spark.sql(f"DESCRIBE DETAIL {tbl}").first()
    return int(r.numFiles), int(r.sizeInBytes)


def median_ms(sql, n=5):
    spark.sql(sql).collect()  # warm-up
    ts = []
    for _ in range(n):
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        ts.append((time.perf_counter() - t0) * 1000)
    return statistics.median(ts)


rows = []
for name, (cols, q) in TARGETS.items():
    tbl = f"{C}.{name}"
    sql = q.format(t=tbl)
    f0, b0 = detail(tbl)
    ms0 = median_ms(sql)
    spark.sql(f"ALTER TABLE {tbl} CLUSTER BY ({cols})")
    spark.sql(f"OPTIMIZE {tbl}")
    spark.sql(f"ANALYZE TABLE {tbl} COMPUTE STATISTICS FOR ALL COLUMNS")
    f1, b1 = detail(tbl)
    ms1 = median_ms(sql)
    rows.append((datetime.now(timezone.utc), name, "CLUSTER BY + OPTIMIZE + ANALYZE", cols,
                 f0, f1, b0, b1, ms0, ms1))
    print(f"{name}: files {f0}->{f1}, bytes {b0}->{b1}, query_ms {ms0:.0f}->{ms1:.0f}")

spark.createDataFrame(rows, "pass_ts timestamp, table_name string, action string, cluster_by string, "
                            "files_before int, files_after int, bytes_before long, bytes_after long, "
                            "query_ms_before double, query_ms_after double") \
    .write.mode("append").saveAsTable(f"{C}.ops.optimization_log")
