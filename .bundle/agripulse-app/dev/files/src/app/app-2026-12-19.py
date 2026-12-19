"""AgriPulse AI - read-only operations view (Streamlit on Databricks Apps).

Reads ONLY the gold schema through the SQL warehouse, as the app's service principal.
"""
import os

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

st.set_page_config(page_title="AgriPulse AI", page_icon="🌾", layout="wide")

CATALOG = os.getenv("AGRIPULSE_CATALOG", "kashish_bhatt")
G = f"{CATALOG}.gold"
SEV_COLOUR = {"HIGH": "#c0392b", "MEDIUM": "#e08e0b", "LOW": "#6b7a8f"}  # semantic: red / amber / neutral


@st.cache_resource
def connection():
    cfg = Config()
    return sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}",
        credentials_provider=lambda: cfg.authenticate,
    )


@st.cache_data(ttl=300, show_spinner="Querying warehouse...")
def query(q: str) -> pd.DataFrame:
    try:
        with connection().cursor() as cur:
            cur.execute(q)
            return cur.fetchall_arrow().to_pandas()
    except Exception:  # connection may have gone stale: reconnect once
        connection.clear()
        with connection().cursor() as cur:
            cur.execute(q)
            return cur.fetchall_arrow().to_pandas()


def load(name: str, q: str) -> pd.DataFrame | None:
    try:
        return query(q)
    except Exception as e:  # noqa: BLE001
        st.error(f"Could not load {name}: {type(e).__name__}: {str(e)[:300]}")
        return None


def freshness(df: pd.DataFrame | None, col: str, label: str):
    if df is not None and not df.empty and col in df:
        st.caption(f"{label}: latest {col} = {df[col].max()} - source: {G}")


st.title("AgriPulse AI - operations overview")
st.caption("Read-only. Data comes from the gold layer; refreshed from the pipeline jobs, cached 5 min.")
t_health, t_anom, t_dq, t_kpi = st.tabs(
    ["Pipeline health", "Anomalies & AI explanations", "Data quality", "Orders & farm KPIs"])

# ------------------------------------------------------------------ pipeline health
with t_health:
    df = load("pipeline health", f"SELECT * FROM {G}.pipeline_health_daily ORDER BY run_date, step")
    if df is not None:
        if df.empty:
            st.info("No pipeline runs logged yet. Run the agripulse-pipeline job.")
        else:
            failed = int(df["failed_steps"].sum())
            total = int(df["step_runs"].sum())
            st.subheader("All steps are healthy" if failed == 0 else
                         f"{failed} of {total} logged steps failed")
            c1, c2, c3 = st.columns(3)
            c1.metric("Logged steps", total)
            c2.metric("Failed steps", failed)
            c3.metric("Rows processed (in)", f"{int(df['rows_in'].sum()):,}")
            piv = df.pivot_table(index="run_date", columns="step", values="avg_duration_sec")
            st.markdown("**Average step duration (seconds)**")
            st.bar_chart(piv)
            st.dataframe(df, use_container_width=True, hide_index=True)
            freshness(df, "run_date", "Health")

# --------------------------------------------------------------------- anomalies
with t_anom:
    df = load("anomalies", f"""
        SELECT a.run_id, a.pipeline_name, a.start_ts, a.predicted_type AS type, a.status,
               round(a.anomaly_score, 3) AS score, e.severity, e.summary, e.likely_cause,
               e.recommended_action
        FROM {G}.workload_anomalies a
        LEFT JOIN {G}.incident_explanations e ON e.incident_id = concat('ANOM:', a.run_id)
        WHERE a.is_anomaly ORDER BY a.start_ts DESC""")
    if df is not None:
        if df.empty:
            st.info("No anomalies flagged. Run the agripulse-anomaly-detection job.")
        else:
            n_high = int((df["severity"] == "HIGH").sum())
            st.subheader(f"{len(df)} flagged runs, {n_high} high severity")
            c1, c2 = st.columns([1, 2])
            with c1:
                st.markdown("**By type**")
                st.bar_chart(df["type"].value_counts())
            with c2:
                pipes = st.multiselect("Pipeline", sorted(df["pipeline_name"].unique()))
                sevs = st.multiselect("Severity", ["HIGH", "MEDIUM", "LOW"])
                view = df
                if pipes: view = view[view["pipeline_name"].isin(pipes)]
                if sevs: view = view[view["severity"].isin(sevs)]
                st.caption(f"{len(view)} shown")
            for _, r in view.iterrows():
                colour = SEV_COLOUR.get(r["severity"], "#6b7a8f")
                with st.expander(f"{r['start_ts']}  |  {r['pipeline_name']}  |  {r['type']}  |  {r['severity']}"):
                    st.markdown(f"<span style='color:{colour};font-weight:600'>{r['severity']}</span>"
                                f" &nbsp; run `{r['run_id']}` &nbsp; score {r['score']}", unsafe_allow_html=True)
                    if pd.isna(r["summary"]):
                        st.info("No AI explanation generated yet for this run.")
                    else:
                        st.markdown(f"**What happened:** {r['summary']}")
                        st.markdown(f"**Likely cause:** {r['likely_cause']}")
                        st.markdown(f"**Recommended action:** {r['recommended_action']}")
                        st.caption("AI-generated from the measured evidence - verify before acting.")
            freshness(df, "start_ts", "Anomalies")

# -------------------------------------------------------------------- data quality
with t_dq:
    df = load("data quality", f"""
        SELECT d.dataset, d.reason, d.quarantined_rows, d.last_seen,
               e.severity, e.summary, e.recommended_action
        FROM {G}.data_quality_summary d
        LEFT JOIN {G}.incident_explanations e
               ON e.incident_id = concat('DQ:', d.dataset, ':', d.reason)
        ORDER BY d.quarantined_rows DESC""")
    if df is not None:
        if df.empty:
            st.info("Nothing quarantined.")
        else:
            st.subheader(f"{int(df['quarantined_rows'].sum())} rows quarantined across "
                         f"{df['dataset'].nunique()} datasets")
            st.bar_chart(df.pivot_table(index="dataset", columns="reason", values="quarantined_rows",
                                        aggfunc="sum").fillna(0))
            st.dataframe(df, use_container_width=True, hide_index=True)
            freshness(df, "last_seen", "Quarantine")

# ------------------------------------------------------------------------- KPIs
with t_kpi:
    o = load("orders", f"SELECT * FROM {G}.orders_daily ORDER BY order_date")
    f = load("farm KPIs", f"SELECT * FROM {G}.farm_daily_kpis ORDER BY op_date")
    if o is not None:
        if o.empty:
            st.info("No orders in gold yet.")
        else:
            st.subheader(f"Revenue {o['revenue'].sum():,.0f} from {int(o['orders'].sum()):,} orders")
            st.markdown("**Daily revenue by crop**")
            st.bar_chart(o.pivot_table(index="order_date", columns="crop", values="revenue", aggfunc="sum"))
            freshness(o, "order_date", "Orders")
    if f is not None:
        if f.empty:
            st.info("No farm operations in gold yet.")
        else:
            st.markdown("**Water used (litres) by farm**")
            st.bar_chart(f.pivot_table(index="op_date", columns="farm_id", values="water_litres", aggfunc="sum"))
            c1, c2 = st.columns(2)
            c1.metric("Input cost", f"{f['input_cost'].sum():,.0f}")
            c2.metric("Labour hours", f"{f['labour_hours'].sum():,.0f}")
            freshness(f, "op_date", "Farm ops")
