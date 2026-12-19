# AgriPulse AI - Engineering Documentation

AI Day Hackathon build. Identifies expensive and failing workloads for an Agriculture enterprise, tells
source-data defects apart from technical failures, and explains each incident with evidence.

Built with the Claude Code CLI, Databricks AI Dev Kit skills and the Databricks CLI only
(profile `AI_DAY`, workspace `https://diggibyte.databricks.com`). No MCP servers or MCP tools were used.
All data is **synthetic**, produced by a seeded generator.

Catalog: `kashish_bhatt` | SQL warehouse: `kashish_bhatt` (Serverless 2X-Small) | Compute: serverless only

## Problem

Teams have limited visibility into failures and data defects. They cannot reliably tell a transient
technical issue from a source-data problem or a downstream dependency, and they cannot see which
workloads are expensive. The goal is a small, repeatable platform with measurable reliability.

## Architecture

```
Seeded generator (CSV + JSON, injected faults)
   -> UC volume bronze.raw_landing (files kept as received)
   -> Auto Loader -> Bronze (all strings, batch id, source file, _rescued_data)
   -> Silver (typing, deduplication, MERGE on business keys) + silver.quarantine (reason codes)
   -> Gold (KPIs, workload_anomalies, anomaly_eval, incident_explanations, monitoring views)
   -> AI/BI dashboard and Databricks App
Ops schema: run_log, injected_issues, anomaly_truth, recovery_snapshots, recovery_log, optimization_log
```

| Layer | Responsibility | Guarantee |
|---|---|---|
| Landing | CSV and JSON files in a volume | Files kept as received |
| Bronze | Auto Loader ingestion, every column a string | Raw evidence, schema drift kept in `_rescued_data` |
| Silver | Typing, deduplication, MERGE | Unique business keys |
| Quarantine | Rejected rows with a reason code | No silent data loss |
| Gold | KPIs, anomalies, explanations, views | Rebuilt deterministically from Silver |
| Ops | Run log, injected issues, recovery log | Audit trail of every run |

## Repository layout

```
agripulse-ai-2026-12-19/
  databricks.yml
  resources/agripulse-silver-gold-2026-12-19.job.yml   (all jobs)
  src/generate-data-2026-12-19.py                       seeded data and fault injection
  src/bronze-ingest-2026-12-19.py                       Auto Loader bronze
  src/silver-gold-pipeline-2026-12-19.py                validation, quarantine, MERGE, gold
  src/anomaly-detection-2026-12-19.py                   IsolationForest + failed-run rule, MLflow
  src/incident-explanations-2026-12-19.py               ai_query explanations
  src/monitoring-optimization-2026-12-19.py             monitoring views, OPTIMIZE
  scripts/recovery-runbook-2026-12-19.py                snapshot, corrupt, compare
  docs/agripulse-ai-readme-2026-12-19.md
agripulse-dashboard-2026-12-19/   AI/BI dashboard bundle
agripulse-app-2026-12-19/         Streamlit Databricks App bundle
```

## Jobs

| Job | Purpose |
|---|---|
| `agripulse-fault-injection` | Generates landing files for chosen batches with a seed |
| `agripulse-pipeline` | bronze_ingest, then silver_gold (parameter `reprocess`) |
| `agripulse-anomaly-detection` | Scores workload anomalies, logs to MLflow |
| `agripulse-incident-explanations` | Writes AI explanations for unexplained incidents |
| `agripulse-monitoring-optimization` | Builds monitoring views, runs OPTIMIZE and ANALYZE |

## How to reproduce

```bash
cd agripulse-ai-2026-12-19
databricks bundle validate --strict -t dev --profile AI_DAY
databricks bundle deploy -t dev --profile AI_DAY
databricks bundle run agripulse_fault_injection -t dev --profile AI_DAY   # seed 42, batches 1,2
databricks bundle run agripulse_pipeline -t dev --profile AI_DAY
databricks bundle run agripulse_anomaly_detection -t dev --profile AI_DAY
databricks bundle run agripulse_incident_explanations -t dev --profile AI_DAY
databricks bundle run agripulse_monitoring_optimization -t dev --profile AI_DAY
```

Re-run fault injection with `batches` set to 3 or 4 to add schema drift, late arrivals and more faults,
then run the pipeline again.

## Pipeline behaviour

- **Incremental:** Auto Loader checkpoints per dataset. A re-run with no new files read and wrote 0 rows.
- **Idempotent:** Silver and quarantine use MERGE on business keys. Gold is rebuilt from Silver.
- **Schema drift:** a new `promo_code` column in batch 3 orders landed in `_rescued_data` without breaking the load.
- **Data quality:** required fields, valid numbers and timestamps, and uniqueness. Bad rows go to
  `silver.quarantine` with a reason code. Duplicates are dropped and counted.

## Fault injection and recovery runbook

1. Snapshot row counts and content checksums for the silver tables (`recovery-runbook snapshot baseline`).
2. Corrupt `silver.orders` in a test run: delete wheat orders and multiply rice prices by 10.
   The script prints the Delta table version, so `RESTORE` is available as a safety net.
3. Compare against the baseline. Only `silver.orders` fails (1,552 rows down to 1,298).
4. Replay from Bronze with `reprocess=true`. This overwrites matched rows, not only newer ones.
5. Snapshot again and compare. All five silver tables match the baseline. Results are in `ops.recovery_log`.

## Machine learning

- **Detector:** unsupervised IsolationForest on per-pipeline robust features. `ops.anomaly_truth` is used
  only to evaluate, never to train.
- **Failed runs:** flagged by a rule as `FAILED_RUN`, since they are operational failures, not workload-shape anomalies.
- **Output:** `gold.workload_anomalies`, `gold.anomaly_eval` and an MLflow run in experiment `agripulse-anomaly-detection`.
- **Result:** 12 of 12 injected workload anomalies flagged, precision, recall and type accuracy all 1.0, on synthetic data.

## AI explanations

- `ai_query` with `system.ai.claude-haiku-5-5` writes a summary and a next action for each incident.
- Incidents are the flagged workload anomalies and failed runs, plus data-quality quarantine groups.
- The prompt holds the measured evidence. Severity is set by fixed rules, and the model writes text only.
- Only incidents without an explanation are sent, so a re-run costs nothing new.
- Result: 31 incidents explained (21 workload, 10 data quality) with 0 failed or unparsed responses.

## Monitoring and optimisation

- Views `gold.pipeline_run_monitor` and `gold.pipeline_health_daily` sit over `ops.run_log`.
- `CLUSTER BY`, `OPTIMIZE` and `ANALYZE` ran on the five silver tables, logged in `ops.optimization_log`.
- Real effect: file consolidation, for example quarantine went from 7 files to 1.
- At about 1,000 rows per table, query-time changes are noise and are not claimed as a speedup.

## Dashboard and app

- **Dashboard:** AI/BI dashboard `AgriPulse AI`, 4 pages, 19 widgets, 9 datasets, published with embedded credentials.
- **App:** `agripulse-ai-kashish`, a Streamlit app on the SQL warehouse. Its service principal has read access
  to the gold schema only. The existing app `agripulse-ai` belongs to another user and was not touched.

## Assumptions

- Synthetic data only. No customer, employee or confidential data is used.
- Anomaly labels come from the same generator that injects the faults.
- Destructive recovery is demonstrated on synthetic tables as a test.
- Scope stays small enough to build and validate during the event.

## Limitations

- The perfect anomaly score reflects synthetic data with clean faults, not real-workload accuracy.
- The dashboard and the app were never seen rendering. The app's Pipeline health tab reads `ops.run_log`,
  which the app cannot access, so it may show an error.
- Two duplicate counts were one short of the injected totals (sensors in batch 3, farm_ops in batch 4). Not investigated.
- The schemas were found deleted mid-build by an unidentified actor. Everything was rebuilt from the seeded generator.
- One unexplained `READ METADATA` grant exists on the gold tables.
- The "likely cause" in explanations largely restates the anomaly type given in the prompt.
- The dashboard uses hard-coded `kashish_bhatt.*` names, so it is not portable to another catalog.
- A non-blocking bundle recommendation was never reviewed.

## Audit

Run history is in `ops.run_log`, injected faults in `ops.injected_issues`, recovery checks in
`ops.recovery_log` and optimisation passes in `ops.optimization_log`.
Nothing was committed, pushed or opened as a pull request.
