"""AgriPulse AI - ML anomaly detection on pipeline workload telemetry.

Unsupervised IsolationForest on per-pipeline robust features. ops.anomaly_truth is used ONLY to
evaluate (precision/recall), never to train. FAILED runs are flagged by rule (they are an
operational failure, not a workload-shape anomaly). Results: gold.workload_anomalies,
gold.anomaly_eval, and an MLflow run.
"""
import argparse
from datetime import datetime, timezone

import mlflow
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from sklearn.ensemble import IsolationForest

ap = argparse.ArgumentParser()
ap.add_argument("--catalog", required=True)
ap.add_argument("--contamination", type=float, default=0.07)
ap.add_argument("--seed", type=int, default=42)
args = ap.parse_args()
C = args.catalog

spark = SparkSession.builder.getOrCreate()
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_tracking_uri("databricks")
mlflow.set_experiment(f"/Users/{user}/agripulse-anomaly-detection")

df = spark.table(f"{C}.silver.pipeline_runs").toPandas()
for c in ["duration_sec", "dbus", "cost_usd", "rows_read", "rows_written", "retries"]:
    df[c] = pd.to_numeric(df[c], errors="coerce")
df["is_failure"] = df["status"] == "FAILED"
ok = df[~df["is_failure"]].copy()

# ----- features, normalised per pipeline (robust: median / MAD)
ok["write_read_ratio"] = ok["rows_written"] / ok["rows_read"].clip(lower=1)
ok["sec_per_krow"] = ok["duration_sec"] / (ok["rows_read"].clip(lower=1) / 1000.0)
g = ok.groupby("pipeline_name")
for col in ["duration_sec", "rows_read", "retries", "write_read_ratio", "sec_per_krow", "cost_usd"]:
    med = g[col].transform("median")
    mad = g[col].transform(lambda s: (s - s.median()).abs().median())
    ok[f"z_{col}"] = ((ok[col] - med) / (1.4826 * mad + 1e-6 + 0.02 * med.abs())).clip(-50, 50)
ok["duration_vs_median"] = ok["duration_sec"] / g["duration_sec"].transform("median")
ok["rows_vs_median"] = ok["rows_read"] / g["rows_read"].transform("median")
FEATS = [f"z_{c}" for c in ["duration_sec", "rows_read", "retries", "write_read_ratio", "sec_per_krow", "cost_usd"]]

with mlflow.start_run(run_name="isolation_forest_workload") as run:
    model = IsolationForest(n_estimators=300, contamination=args.contamination,
                            random_state=args.seed).fit(ok[FEATS])
    ok["anomaly_score"] = -model.score_samples(ok[FEATS])  # higher = more anomalous
    ok["is_anomaly"] = model.predict(ok[FEATS]) == -1


    def classify(r):
        if not r.is_anomaly:
            return None
        if r.write_read_ratio > 1.5:
            return "DUPLICATE_BATCH"
        if r.retries >= 5:
            return "RETRY_STORM"
        if r.rows_vs_median > 3:
            return "FULL_RELOAD"
        if r.duration_vs_median > 2.2:
            return "SMALL_FILES"
        return "UNCLASSIFIED"


    ok["predicted_type"] = ok.apply(classify, axis=1)

    # ----- evaluation vs ground truth (successful runs only)
    truth = spark.table(f"{C}.ops.anomaly_truth").toPandas().rename(columns={"anomaly_type": "true_type"})
    ev = ok.merge(truth[["run_id", "true_type"]], on="run_id", how="left")
    y, p = ev["true_type"].notna(), ev["is_anomaly"]
    tp, fp, fn = int((y & p).sum()), int((~y & p).sum()), int((y & ~p).sum())
    precision = tp / max(tp + fp, 1)
    recall = tp / max(tp + fn, 1)
    f1 = 2 * precision * recall / max(precision + recall, 1e-9)
    hit = ev[y & p]
    type_acc = float((hit["true_type"] == hit["predicted_type"]).mean()) if len(hit) else 0.0
    mlflow.log_params({"model": "IsolationForest", "n_estimators": 300,
                       "contamination": args.contamination, "seed": args.seed, "features": ",".join(FEATS)})
    mlflow.log_metrics({"precision": precision, "recall": recall, "f1": f1, "type_accuracy": type_acc,
                        "tp": tp, "fp": fp, "fn": fn, "n_runs_scored": len(ok)})
    mlflow_run_id = run.info.run_id

# ----- failed runs: rule-based
fail = df[df["is_failure"]].copy()
fail["anomaly_score"], fail["is_anomaly"], fail["predicted_type"] = 1.0, True, "FAILED_RUN"
for c in ["write_read_ratio", "duration_vs_median", "rows_vs_median"]:
    fail[c] = np.nan

cols = ["run_id", "pipeline_name", "start_ts", "status", "error_class", "duration_sec", "rows_read",
        "rows_written", "retries", "cost_usd", "write_read_ratio", "duration_vs_median", "rows_vs_median",
        "anomaly_score", "is_anomaly", "predicted_type"]
out = pd.concat([ok[cols], fail[cols]], ignore_index=True)
out["model_run_id"] = mlflow_run_id
out["scored_ts"] = datetime.now(timezone.utc)
out = out.merge(truth[["run_id", "true_type"]], on="run_id", how="left")
sdf = spark.createDataFrame(out.astype(object).where(out.notna(), None))
sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{C}.gold.workload_anomalies")

ev_rows = [("isolation_forest", args.contamination, len(ok), tp, fp, fn, precision, recall, f1, type_acc,
            mlflow_run_id, datetime.now(timezone.utc))]
spark.createDataFrame(ev_rows, "model string, contamination double, n_runs long, tp long, fp long, fn long, "
                               "precision double, recall double, f1 double, type_accuracy double, "
                               "mlflow_run_id string, evaluated_ts timestamp") \
    .write.mode("append").saveAsTable(f"{C}.gold.anomaly_eval")

print(f"MLFLOW_RUN={mlflow_run_id}")
print(f"precision={precision:.3f} recall={recall:.3f} f1={f1:.3f} type_accuracy={type_acc:.3f} tp={tp} fp={fp} fn={fn}")
print("flagged:", int(out["is_anomaly"].sum()), "of", len(out))
print("missed:", ev[y & ~p][["run_id", "true_type"]].to_dict("records"))
print("false positives:", ev[~y & p][["run_id", "predicted_type"]].to_dict("records"))
