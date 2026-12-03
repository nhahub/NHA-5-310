from decimal import Decimal

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st

st.set_page_config(page_title="Analytics | Data Warehouse", page_icon="📊", layout="wide")

DB = dict(host="localhost", port=5432, dbname="patients",
          user="monitor", password="monitor123")

RISK_COLORS = {"Normal": "#22c55e", "Warning": "#f59e0b", "Critical": "#ef4444"}
RISK_ORDER = ["Normal", "Warning", "Critical"]

st.markdown("""
<style>
.stApp {
    background: linear-gradient(135deg, #0a1220 0%, #0e2740 45%, #0b3b3c 100%);
    background-attachment: fixed;
}
.stApp::before {
    content: ""; position: fixed; inset: 0; pointer-events: none; z-index: 0;
    background-image:
        url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='700' height='220' viewBox='0 0 700 220'><path d='M0 110 H200 L220 110 L236 45 L258 175 L280 75 L296 110 H700' fill='none' stroke='deepskyblue' stroke-opacity='0.10' stroke-width='2'/></svg>"),
        url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='120' height='120' viewBox='0 0 120 120'><path d='M50 20h20v30h30v20H70v30H50V70H20V50h30z' fill='white' fill-opacity='0.025'/></svg>");
    background-repeat: repeat, repeat;
}
<<<<<<< HEAD
/* header زجاجي (blur) بدل الأسود */
header[data-testid="stHeader"] {background: transparent;}
section[data-testid="stSidebar"] {background: rgba(8, 15, 28, .88);}
.block-container {padding-top: 1.5rem; position: relative;}
=======
header[data-testid="stHeader"] {background: transparent;}
section[data-testid="stSidebar"] {background: rgba(8, 15, 28, .88);}
.block-container {padding-top: 1.5rem; position: relative; z-index: 1;}
>>>>>>> 60a92950a1bfc31a7a49e368f8d1285da8651484
div[data-testid="stMetric"] {background: rgba(255,255,255,.07); border-radius: 12px;
    padding: 12px 16px; border-left: 5px solid #38bdf8; box-shadow: 0 4px 14px rgba(0,0,0,.25);}
</style>
""", unsafe_allow_html=True)


# ---------------------------------------------------------------- helpers
@st.cache_data(ttl=20, show_spinner=False)
def q(sql, params=None):
    conn = psycopg2.connect(**DB)
    try:
        df = pd.read_sql(sql, conn, params=params)
    finally:
        conn.close()
    # NUMERIC columns come back as Decimal objects -> convert so plotly/pandas can use them
    for col in df.select_dtypes(include="object").columns:
        if df[col].map(lambda v: isinstance(v, Decimal)).any():
            df[col] = df[col].astype(float)
    return df


def style(fig, height=340):
    fig.update_layout(template="plotly_dark", height=height,
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(255,255,255,0.03)",
                      margin=dict(l=10, r=10, t=45, b=10))
    return fig


def show(fig):
    st.plotly_chart(fig, use_container_width=True)


def kpi(value, suffix="", digits=None):
    if value is None or pd.isna(value):
        return "n/a"
    if digits is not None:
        return f"{float(value):,.{digits}f}{suffix}"
    return f"{int(value):,}{suffix}"


# ---------------------------------------------------------------- header + sanity check
st.title("📊 Analytics: Data Warehouse")
st.caption("Historical analysis on the star schema (`dwh`), loaded incrementally by the ETL job.")

try:
    kpis = q("SELECT * FROM dwh.vw_executive_kpis").iloc[0]
    patients_df = q("SELECT DISTINCT patient_id FROM dwh.dim_patient ORDER BY patient_id")
except Exception as exc:
    st.error("The data warehouse is not available yet. Start the ETL job "
             "(`python dwh/etl.py` or `docker compose up -d etl`) and refresh.")
    st.code(str(exc))
    st.stop()

if int(kpis["vital_readings"]) == 0:
    st.warning("The warehouse is empty. Make sure the Producer and Spark job are running, "
               "then wait a few seconds for the ETL to load the first batch.")
    st.stop()

# ---------------------------------------------------------------- sidebar filters
st.sidebar.header("Filters")
WINDOWS = {"Last hour": 1, "Last 6 hours": 6, "Last 24 hours": 24,
           "Last 7 days": 168, "All time": 87600}
window = st.sidebar.selectbox("Time window", list(WINDOWS), index=2)
selected = st.sidebar.multiselect("Patients", patients_df["patient_id"].tolist(),
                                  default=patients_df["patient_id"].tolist())
if st.sidebar.button("🔄 Refresh data"):
    st.cache_data.clear()
    st.rerun()
if not selected:
    st.info("Select at least one patient.")
    st.stop()

hours = WINDOWS[window]
unit = "minute" if hours <= 6 else "hour" if hours <= 168 else "day"
P = {"pat": selected, "hours": hours, "unit": unit}
W = "patient_id = ANY(%(pat)s) AND reading_time >= now() - make_interval(hours => %(hours)s)"

# ---------------------------------------------------------------- KPIs
r1 = st.columns(4)
r1[0].metric("Patients", kpi(kpis["patients"]))
r1[1].metric("Vital readings", kpi(kpis["vital_readings"]))
r1[2].metric("Critical rate", kpi(kpis["critical_rate_pct"], " %", 2))
r1[3].metric("Critical alerts", kpi(kpis["critical_alerts"]))
r2 = st.columns(4)
r2[0].metric("Avg pipeline latency", kpi(kpis["avg_latency_sec"], " s", 2))
r2[1].metric("P95 pipeline latency", kpi(kpis["p95_latency_sec"], " s", 2))
r2[2].metric("Late events", kpi(kpis["late_event_rate_pct"], " %", 2))
r2[3].metric("Abnormal lab results", kpi(kpis["abnormal_lab_rate_pct"], " %", 2))
st.write("")

tab_risk, tab_vitals, tab_labs, tab_symp, tab_pipe, tab_data = st.tabs(
    ["🚦 Risk overview", "❤️ Vitals", "🧪 Laboratory", "😣 Symptoms",
     "⚙️ Pipeline & data quality", "🗂️ Data explorer"])

# ================================================================ RISK OVERVIEW
with tab_risk:
    risk_pat = q(f"""SELECT patient_id, risk_level, count(*) AS readings
                     FROM dwh.vw_vitals_enriched WHERE {W} GROUP BY 1, 2 ORDER BY 1""", P)
    if risk_pat.empty:
        st.info("No readings in this window.")
    else:
        c1, c2 = st.columns([3, 2])
        with c1:
            fig = px.bar(risk_pat, x="patient_id", y="readings", color="risk_level",
                         color_discrete_map=RISK_COLORS, category_orders={"risk_level": RISK_ORDER},
                         title="Readings by patient and risk level")
            show(style(fig))
        with c2:
            tot = risk_pat.groupby("risk_level", as_index=False)["readings"].sum()
            fig = px.pie(tot, names="risk_level", values="readings", hole=.55,
                         color="risk_level", color_discrete_map=RISK_COLORS,
                         title="Overall risk distribution")
            show(style(fig))

        trend = q(f"""SELECT date_trunc(%(unit)s, reading_time) AS bucket, risk_level, count(*) AS readings
                      FROM dwh.vw_vitals_enriched WHERE {W} GROUP BY 1, 2 ORDER BY 1""", P)
        fig = px.bar(trend, x="bucket", y="readings", color="risk_level",
                     color_discrete_map=RISK_COLORS, category_orders={"risk_level": RISK_ORDER},
                     title=f"Risk trend over time (per {unit})")
        show(style(fig))

        heat = q(f"""SELECT patient_id, hour_24,
                            round(100.0 * count(*) FILTER (WHERE risk_level = 'Critical') / count(*), 1) AS critical_pct
                     FROM dwh.vw_vitals_enriched WHERE {W} GROUP BY 1, 2""", P)
        pivot = heat.pivot(index="patient_id", columns="hour_24", values="critical_pct")
        fig = px.imshow(pivot, aspect="auto", color_continuous_scale="Reds",
                        labels=dict(x="Hour of day (UTC)", y="Patient", color="Critical %"),
                        title="Critical readings (%) by patient and hour of day")
        show(style(fig, 360))

        st.subheader("Patient risk summary")
<<<<<<< HEAD
        # محسوب من vw_vitals_enriched عشان يتأثر بالـ Time window (الـ view الجاهز تراكمي من الأول)
        summary = q(f"""SELECT patient_id,
                               count(*) AS readings,
                               count(*) FILTER (WHERE risk_level = 'Normal')   AS normal_readings,
                               count(*) FILTER (WHERE risk_level = 'Warning')  AS warning_readings,
                               count(*) FILTER (WHERE risk_level = 'Critical') AS critical_readings,
                               round(100.0 * count(*) FILTER (WHERE risk_level = 'Critical') / count(*), 2) AS critical_pct,
                               round(avg(temperature), 2)  AS avg_temperature,
                               round(avg(heart_rate), 1)   AS avg_heart_rate,
                               round(avg(oxygen_level), 1) AS avg_oxygen,
                               max(reading_time)           AS last_reading_time
                        FROM dwh.vw_vitals_enriched WHERE {W}
                        GROUP BY 1 ORDER BY critical_pct DESC""", P)
=======
        summary = q("SELECT * FROM dwh.vw_patient_risk_summary WHERE patient_id = ANY(%(pat)s) "
                    "ORDER BY critical_pct DESC", P)
>>>>>>> 60a92950a1bfc31a7a49e368f8d1285da8651484
        st.dataframe(summary, use_container_width=True, hide_index=True)

# ================================================================ VITALS
with tab_vitals:
    METRICS = {"Temperature (°C)": "temperature", "Heart rate (bpm)": "heart_rate",
               "Oxygen level (%)": "oxygen_level", "Systolic BP": "systolic_bp",
               "Diastolic BP": "diastolic_bp", "Pulse pressure": "pulse_pressure"}
    label = st.selectbox("Metric", list(METRICS))
    col = METRICS[label]

    series = q(f"""SELECT date_trunc(%(unit)s, reading_time) AS bucket, patient_id,
                          round(avg({col}), 2) AS avg_value, max({col}) AS max_value, min({col}) AS min_value
                   FROM dwh.vw_vitals_enriched WHERE {W} GROUP BY 1, 2 ORDER BY 1""", P)
    if series.empty:
        st.info("No readings in this window.")
    else:
        fig = px.line(series, x="bucket", y="avg_value", color="patient_id", markers=True,
                      title=f"Average {label} per {unit}")
        show(style(fig))

        c1, c2 = st.columns(2)
        with c1:
            dist = q(f"""SELECT patient_id, {col} AS value FROM dwh.vw_vitals_enriched
                         WHERE {W} ORDER BY reading_time DESC LIMIT 20000""", P)
            fig = px.box(dist, x="patient_id", y="value", color="patient_id",
                         title=f"{label}: distribution per patient")
            fig.update_layout(showlegend=False)
            show(style(fig))
        with c2:
            flags = q(f"""SELECT patient_id,
                                 count(*) FILTER (WHERE is_high_temp)  AS high_temperature,
                                 count(*) FILTER (WHERE is_high_hr)    AS high_heart_rate,
                                 count(*) FILTER (WHERE is_low_oxygen) AS low_oxygen
                          FROM dwh.vw_vitals_enriched WHERE {W} GROUP BY 1 ORDER BY 1""", P)
            long = flags.melt(id_vars="patient_id", var_name="risk_factor", value_name="readings")
            long["risk_factor"] = long["risk_factor"].str.replace("_", " ").str.capitalize()
            fig = px.bar(long, x="patient_id", y="readings", color="risk_factor", barmode="group",
                         title="Threshold breaches by risk factor")
            show(style(fig))

        st.subheader("Hourly profile")
        hourly = q("""SELECT * FROM dwh.vw_patient_hourly_vitals
                      WHERE patient_id = ANY(%(pat)s)
                        AND hour_start >= now() - make_interval(hours => %(hours)s)
                      ORDER BY hour_start DESC, patient_id""", P)
        st.dataframe(hourly, use_container_width=True, hide_index=True, height=320)

# ================================================================ LABS
with tab_labs:
    labs_all = q("""SELECT * FROM dwh.vw_lab_summary WHERE patient_id = ANY(%(pat)s)""", P)
    if labs_all.empty:
        st.info("No laboratory results yet (the producer sends one every ~20 seconds).")
    else:
        heat = labs_all.pivot(index="patient_id", columns="metric", values="abnormal_pct")
        fig = px.imshow(heat, aspect="auto", color_continuous_scale="OrRd", text_auto=".0f",
                        labels=dict(x="Test", y="Patient", color="Abnormal %"),
                        title="Abnormal results (%) by patient and test")
        show(style(fig))

        tests = q("SELECT metric, test_name FROM dwh.dim_lab_test ORDER BY metric")
        names = dict(zip(tests["metric"], tests["test_name"]))
        metric = st.selectbox("Test", tests["metric"].tolist(),
                              format_func=lambda m: f"{m}: {names[m]}")
        series = q("""SELECT result_reported_at, patient_id, lab_value, risk_level, unit,
                             warning_below, critical_below
                      FROM dwh.vw_labs_enriched
                      WHERE metric = %(m)s AND patient_id = ANY(%(pat)s)
                        AND result_reported_at >= now() - make_interval(hours => %(hours)s)
                      ORDER BY result_reported_at""", {**P, "m": metric})
        if series.empty:
            st.info("No results for this test in the selected window.")
        else:
            fig = px.scatter(series, x="result_reported_at", y="lab_value", color="risk_level",
                             symbol="patient_id", color_discrete_map=RISK_COLORS,
                             category_orders={"risk_level": RISK_ORDER},
                             labels={"lab_value": f"Value ({series['unit'].iloc[0]})",
                                     "result_reported_at": "Result time"},
                             title=f"{names[metric]} results over time")
            fig.add_hline(y=float(series["warning_below"].iloc[0]), line_dash="dot",
                          line_color=RISK_COLORS["Warning"], annotation_text="Warning below")
            fig.add_hline(y=float(series["critical_below"].iloc[0]), line_dash="dot",
                          line_color=RISK_COLORS["Critical"], annotation_text="Critical below")
            show(style(fig, 380))

        st.subheader("Laboratory summary")
        st.dataframe(labs_all, use_container_width=True, hide_index=True)

# ================================================================ SYMPTOMS
with tab_symp:
    NW = "patient_id = ANY(%(pat)s) AND recorded_at >= now() - make_interval(hours => %(hours)s)"
    per_patient = q(f"""SELECT patient_id, count(*) AS reports,
                               round(avg(pain_level), 2) AS avg_pain,
                               round(avg(nausea_level), 2) AS avg_nausea
                        FROM dwh.vw_nursing_enriched WHERE {NW} GROUP BY 1 ORDER BY 1""", P)
    if per_patient.empty:
        st.info("No nursing reports in this window.")
    else:
        long = per_patient.melt(id_vars=["patient_id", "reports"], value_vars=["avg_pain", "avg_nausea"],
                                var_name="symptom", value_name="average score")
        long["symptom"] = long["symptom"].map({"avg_pain": "Pain", "avg_nausea": "Nausea"})
        fig = px.bar(long, x="patient_id", y="average score", color="symptom", barmode="group",
                     title="Average symptom score per patient (0-10)")
        show(style(fig))

        trend = q(f"""SELECT date_trunc(%(unit)s, recorded_at) AS bucket, patient_id,
                             round(avg(pain_level), 2) AS pain, round(avg(nausea_level), 2) AS nausea
                      FROM dwh.vw_nursing_enriched WHERE {NW} GROUP BY 1, 2 ORDER BY 1""", P)
        c1, c2 = st.columns(2)
        with c1:
            show(style(px.line(trend, x="bucket", y="pain", color="patient_id", markers=True,
                               title="Pain trend")))
        with c2:
            show(style(px.line(trend, x="bucket", y="nausea", color="patient_id", markers=True,
                               title="Nausea trend")))
        st.dataframe(per_patient, use_container_width=True, hide_index=True)

# ================================================================ PIPELINE & DATA QUALITY
with tab_pipe:
    perf = q("""SELECT date_trunc(%(unit)s, reading_time) AS bucket, count(*) AS events,
                       avg(pipeline_latency_sec) AS avg_latency,
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY pipeline_latency_sec) AS p95_latency,
                       100.0 * count(*) FILTER (WHERE is_late) / count(*) AS late_pct
                FROM dwh.fact_vitals
                WHERE reading_time >= now() - make_interval(hours => %(hours)s)
                GROUP BY 1 ORDER BY 1""", P)
    c1, c2 = st.columns(2)
    with c1:
        if perf.empty:
            st.info("No data in this window.")
        else:
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=perf["bucket"], y=perf["avg_latency"], name="Average",
                                     mode="lines+markers"))
            fig.add_trace(go.Scatter(x=perf["bucket"], y=perf["p95_latency"], name="P95",
                                     mode="lines+markers"))
            fig.update_layout(title="Publication-to-database latency (s)")
            show(style(fig))
    with c2:
        if not perf.empty:
            fig = px.bar(perf, x="bucket", y="late_pct", title="Late events (%)")
            show(style(fig))

    c3, c4 = st.columns(2)
    with c3:
        dq = q("SELECT * FROM dwh.vw_data_quality ORDER BY rejected_count DESC")
        if dq.empty:
            st.info("No rejected events yet.")
        else:
            fig = px.bar(dq, x="rejected_count", y="reason_code", color="category", orientation="h",
                         title="Rejected events by reason")
            fig.update_layout(yaxis=dict(categoryorder="total ascending"))
            show(style(fig, 420))
    with c4:
        thr = q("SELECT * FROM dwh.vw_pipeline_throughput ORDER BY snapshot_at")
        if thr.empty:
            st.info("No throughput snapshots yet.")
        else:
            fig = go.Figure()
            for colname, label in [("accepted", "Accepted"), ("rejected", "Rejected"),
                                   ("duplicate_count", "Duplicate")]:
                fig.add_trace(go.Scatter(x=thr["snapshot_at"], y=thr[colname], name=label, mode="lines"))
            fig.update_layout(title="Cumulative pipeline counters")
            show(style(fig, 420))

    st.subheader("Reconciliation: operational DB vs warehouse")
    rec = q("""SELECT 'Vital readings' AS dataset,
                      (SELECT count(*) FROM public.patient_readings) AS source_rows,
                      (SELECT count(*) FROM dwh.fact_vitals)         AS warehouse_rows
               UNION ALL SELECT 'Nursing reports',
                      (SELECT count(*) FROM public.nursing_reports), (SELECT count(*) FROM dwh.fact_nursing)
               UNION ALL SELECT 'Lab results',
                      (SELECT count(*) FROM public.lab_results), (SELECT count(*) FROM dwh.fact_labs)
               UNION ALL SELECT 'Rejected events',
                      (SELECT count(*) FROM public.rejected_events), (SELECT count(*) FROM dwh.fact_rejected_events)""")
    rec["not_yet_loaded"] = rec["source_rows"] - rec["warehouse_rows"]
    st.dataframe(rec, use_container_width=True, hide_index=True)
    st.caption("`not_yet_loaded` should be 0 (or a few rows right after new data arrives).")
    st.dataframe(q("SELECT * FROM dwh.etl_watermark ORDER BY source_table"),
                 use_container_width=True, hide_index=True)

# ================================================================ DATA EXPLORER
with tab_data:
    VIEWS = ["vw_vitals_enriched", "vw_patient_hourly_vitals", "vw_patient_risk_summary",
             "vw_daily_risk_summary", "vw_labs_enriched", "vw_lab_summary", "vw_nursing_enriched",
             "vw_symptom_summary", "vw_data_quality", "vw_hourly_pipeline_performance",
             "vw_pipeline_throughput"]
    view = st.selectbox("Warehouse view", VIEWS)
    limit = st.slider("Max rows", 100, 5000, 1000, step=100)
    data = q(f"SELECT * FROM dwh.{view} LIMIT {int(limit)}")   # view name comes from the fixed list above
    st.dataframe(data, use_container_width=True, hide_index=True, height=420)
    st.download_button("⬇️ Download CSV", data.to_csv(index=False).encode("utf-8"),
                       file_name=f"{view}.csv", mime="text/csv")