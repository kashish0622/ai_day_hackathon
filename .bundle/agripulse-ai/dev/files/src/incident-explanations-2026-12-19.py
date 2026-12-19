"""AgriPulse AI - AI-powered incident explanations (Databricks ai_query).

Incidents = flagged workload anomalies + data-quality quarantine groups. Each is explained by a
hosted model service with the measured evidence in the prompt. Severity is rule-based (the model
writes text only). Idempotent: only incidents without an explanation yet are sent to the model.
"""
import argparse

from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--catalog", required=True)
ap.add_argument("--model", default="system.ai.claude-haiku-5-5")
args = ap.parse_args()
C, MODEL = args.catalog, args.model
spark = SparkSession.builder.getOrCreate()

spark.sql(f"""CREATE TABLE IF NOT EXISTS {C}.gold.incident_explanations (
  incident_id STRING, incident_type STRING, subject STRING, category STRING, severity STRING,
  evidence STRING, summary STRING, likely_cause STRING, recommended_action STRING,
  model STRING, error_message STRING, generated_ts TIMESTAMP)""")

DEFS = """Definitions: DUPLICATE_BATCH = same batch loaded twice so rows_written is about 2x rows_read;
RETRY_STORM = many task retries (transient fault or upstream throttling) inflating runtime/cost;
SMALL_FILES = many tiny files make the run several times slower with unchanged row counts;
FULL_RELOAD = a full table reload instead of an incremental load (rows_read several times normal);
FAILED_RUN = the run ended FAILED with the given error_class."""

SCHEMA = "summary STRING, likely_cause STRING, recommended_action STRING"
FMT = ('Respond ONLY with JSON: {"summary": "<1 sentence>", "likely_cause": "<1 sentence>", '
       '"recommended_action": "<1-2 concrete steps>"}. Use only the evidence given; do not invent numbers.')

NEW = f"""
WITH candidates AS (
  SELECT concat('ANOM:', run_id) AS incident_id, 'WORKLOAD' AS incident_type, run_id AS subject,
         predicted_type AS category,
         CASE WHEN predicted_type IN ('FAILED_RUN','FULL_RELOAD','DUPLICATE_BATCH') THEN 'HIGH'
              WHEN predicted_type = 'RETRY_STORM' THEN 'MEDIUM' ELSE 'LOW' END AS severity,
         concat('pipeline=', pipeline_name, '; type=', predicted_type, '; status=', status,
                '; error_class=', coalesce(error_class,'none'),
                '; duration_sec=', duration_sec, ' (', coalesce(cast(round(duration_vs_median,1) AS STRING),'n/a'), 'x pipeline median)',
                '; rows_read=', rows_read, ' (', coalesce(cast(round(rows_vs_median,1) AS STRING),'n/a'), 'x median)',
                '; rows_written=', rows_written, '; write_read_ratio=', coalesce(cast(round(write_read_ratio,2) AS STRING),'n/a'),
                '; retries=', retries, '; anomaly_score=', round(anomaly_score,3)) AS evidence
  FROM {C}.gold.workload_anomalies WHERE is_anomaly
  UNION ALL
  SELECT concat('DQ:', dataset, ':', reason), 'DATA_QUALITY', dataset, reason,
         CASE WHEN quarantined_rows >= 10 THEN 'MEDIUM' ELSE 'LOW' END,
         concat('dataset=', dataset, '; rule=', reason, '; rows_quarantined=', quarantined_rows,
                '; last_seen=', last_seen)
  FROM {C}.gold.data_quality_summary
), todo AS (
  SELECT c.* FROM candidates c
  LEFT ANTI JOIN {C}.gold.incident_explanations e ON e.incident_id = c.incident_id
), asked AS (
  SELECT *, ai_query('{MODEL}',
      concat('You are an SRE assistant for an agriculture data platform. {DEFS} ',
             'Incident type: ', incident_type, '. Evidence: ', evidence, '. {FMT}'),
      failOnError => false) AS r
  FROM todo
)
SELECT incident_id, incident_type, subject, category, severity, evidence,
       j.summary, j.likely_cause, j.recommended_action,
       '{MODEL}' AS model, r.errorMessage AS error_message, current_timestamp() AS generated_ts
FROM (SELECT *, from_json(regexp_replace(regexp_replace(r.result, '^```(json)?', ''), '```$', ''),
                          '{SCHEMA}') AS j FROM asked)
"""

before = spark.table(f"{C}.gold.incident_explanations").count()
spark.sql(f"INSERT INTO {C}.gold.incident_explanations " + NEW)  # model called exactly once per new incident
total = spark.table(f"{C}.gold.incident_explanations").count()
n = total - before
bad = spark.sql(f"SELECT count(*) FROM {C}.gold.incident_explanations "
                f"WHERE error_message IS NOT NULL OR summary IS NULL").first()[0]
print(f"new_explanations={n} total={total} failed_or_unparsed={bad}")
