import pandas as pd
import plotly.graph_objects as go
import psycopg2
import streamlit as st

st.set_page_config(page_title="Patient Monitoring", page_icon="🏥", layout="wide")

DB = dict(host="localhost", port=5432, dbname="patients",
          user="monitor", password="monitor123")

COLORS = {"Normal": "#22c55e", "Warning": "#f59e0b", "Critical": "#ef4444", "None": "#9ca3af"}
ICONS = {"Normal": "🟢", "Warning": "🟡", "Critical": "🔴"}
<<<<<<< HEAD
TABLE_H = 320  # ارتفاع ثابت للجداول
=======
TABLE_H = 320  # ارتفاع ثابت للجداول عشان متتنطش وتختفي
>>>>>>> 60a92950a1bfc31a7a49e368f8d1285da8651484

# ---------------- Style + Background ----------------
# مفيش أي لون ثابت للخلفية أو الكلام هنا: الخلفية والنص بيجوا من ثيم Streamlit نفسه
# (فبيتغيروا فوراً لما تدوس Light/Dark من غير ريفريش)، واحنا بنضيف فوقيهم بس
# طبقة شفافة (تركواز/أزرق) ونمط ECG، وكروت بلون رمادي شفاف بيشتغل على الفاتح والغامق.
st.markdown("""
<style>
/* ===== Background: ECG pattern + medical tint (شفافة عشان تشتغل مع الاتنين) ===== */
.stApp::before {
    content: "";
    position: fixed; inset: 0; pointer-events: none; z-index: 0;
    background-image:
        url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='700' height='220' viewBox='0 0 700 220'><path d='M0 110 H200 L220 110 L236 45 L258 175 L280 75 L296 110 H700' fill='none' stroke='deepskyblue' stroke-opacity='0.18' stroke-width='2'/></svg>"),
        url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='120' height='120' viewBox='0 0 120 120'><path d='M50 20h20v30h30v20H70v30H50V70H20V50h30z' fill='teal' fill-opacity='0.05'/></svg>"),
        linear-gradient(135deg, rgba(14,165,233,.16) 0%, rgba(13,148,136,.10) 50%, rgba(16,185,129,.16) 100%);
    background-repeat: repeat, repeat, no-repeat;
}
header[data-testid="stHeader"] {background: transparent;}
<<<<<<< HEAD
.block-container {padding-top: 1.5rem; position: relative;}  /* من غير z-index عشان الـ fullscreen بتاع الجداول يطلع فوق الـ header */
=======
.block-container {padding-top: 1.5rem; position: relative; z-index: 1;}
>>>>>>> 60a92950a1bfc31a7a49e368f8d1285da8651484

/* ===== منع الاختفاء/الشفافية وقت الـ refresh ===== */
div[data-stale="true"], .stale-element, [data-testid="stale-element"] {
    opacity: 1 !important; transition: none !important;
}

/* ===== Components ===== */
.banner {padding: 18px 24px; border-radius: 14px; color: white;
         display: flex; justify-content: space-between; align-items: center;
         box-shadow: 0 6px 24px rgba(0,0,0,.25);}
.banner h2 {margin: 0; color: white;}
.banner span {opacity: .92; font-size: 14px;}
.card {background: rgba(128,128,128,.13); backdrop-filter: blur(6px);
       border-radius: 12px; padding: 14px 16px;
       border: 1px solid rgba(128,128,128,.22);
       border-left: 6px solid var(--c); box-shadow: 0 4px 14px rgba(0,0,0,.12);}
.card .label {font-size: 13px; opacity: .75;}
.card .value {font-size: 26px; font-weight: 700;}
.strip {display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 10px;}
.chip {background: rgba(128,128,128,.15); border-radius: 999px; padding: 4px 12px;
       font-size: 13px; border: 1px solid rgba(128,128,128,.28);}
</style>
""", unsafe_allow_html=True)


<<<<<<< HEAD
def show_table(df, **kwargs):
    """جدول بارتفاع ثابت."""
    st.dataframe(df, use_container_width=True, hide_index=True, height=TABLE_H, **kwargs)


=======
>>>>>>> 60a92950a1bfc31a7a49e368f8d1285da8651484
def query(sql, params=None):
    conn = psycopg2.connect(**DB)
    try:
        return pd.read_sql(sql, conn, params=params)
    finally:
        conn.close()


def level(value, warn, crit, low_is_bad=False):
    if low_is_bad:
        return "Critical" if value <= crit else "Warning" if value <= warn else "Normal"
    return "Critical" if value >= crit else "Warning" if value >= warn else "Normal"


def card(col, label, value, lvl):
    col.markdown(
        f'<div class="card" style="--c:{COLORS[lvl]}">'
        f'<div class="label">{label}</div><div class="value">{value}</div></div>',
        unsafe_allow_html=True)


def chart(df, column, title, warn, crit, x="reading_time"):
    if df.empty:
        st.info(f"{title}: no data available")
        return
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df[x], y=df[column], mode="lines+markers",
                             line=dict(color="#0ea5e9", width=2), marker=dict(size=4)))
    fig.add_hline(y=warn, line_dash="dot", line_color=COLORS["Warning"],
                  annotation_text="Warning", annotation_position="top left")
    fig.add_hline(y=crit, line_dash="dot", line_color=COLORS["Critical"],
                  annotation_text="Critical", annotation_position="top left")
    # ألوان الخطوط والنصوص بتيجي من ثيم Streamlit (theme="streamlit") فبتتغير لوحدها
    fig.update_layout(title=title, height=280, margin=dict(l=10, r=10, t=40, b=10),
                      showlegend=False,
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(128,128,128,0.08)")
    st.plotly_chart(fig, use_container_width=True, theme="streamlit")


# ---------------- Sidebar (ثابت، مش جوه الـ fragment) ----------------
st.sidebar.title("🏥 Monitoring")

patients = query("SELECT DISTINCT patient_id FROM patient_readings ORDER BY patient_id")
if patients.empty:
    st.warning("No data yet. Start the Producer and the Spark job.")
    st.stop()

patient = st.sidebar.selectbox("Select Patient", patients["patient_id"])
n_readings = st.sidebar.slider("Number of readings", 20, 300, 60)
auto = st.sidebar.checkbox("Auto refresh (5s)", value=True)


# ---------------- Live section ----------------
# الـ fragment بيعمل refresh للجزء ده بس كل 5 ثواني من غير ما الصفحة كلها تتعمل rerun،
# فالجداول والكروت مبتختفيش ومبتتنطش.
@st.fragment(run_every=5 if auto else None)
def live(patient, n_readings):
    # ---- كل الداتا بتتجاب مرة واحدة في الأول ----
    overview = query("""SELECT DISTINCT ON (patient_id) patient_id, risk_level
                        FROM patient_readings ORDER BY patient_id, reading_time DESC""")
    hist = query("""SELECT * FROM (
                        SELECT * FROM patient_readings WHERE patient_id = %s
                        ORDER BY reading_time DESC LIMIT %s) t
                    ORDER BY reading_time""", (patient, n_readings))
    nursing = query("""SELECT * FROM (
                           SELECT * FROM nursing_reports WHERE patient_id = %s
                           ORDER BY recorded_at DESC LIMIT %s) t
                       ORDER BY recorded_at""", (patient, n_readings))
    labs = query("""SELECT DISTINCT ON (metric) metric, value, unit, result_reported_at
                    FROM lab_results WHERE patient_id = %s
                    ORDER BY metric, result_reported_at DESC""", (patient,))
    counters = query("SELECT metric, value FROM pipeline_counters")
    alerts = query("""SELECT patient_id, reading_time, detected_risk
                      FROM patient_readings WHERE alert_status = TRUE
                      ORDER BY reading_time DESC LIMIT 10""")
    rejected = query("""SELECT received_at,
                               CASE WHEN reason IN ('unknown_patient', 'missing_patient_or_session')
                                    THEN 'UNKNOWN' ELSE patient_id END AS patient_id,
                               event_type, reason
                        FROM rejected_events ORDER BY id DESC LIMIT 10""")
    cnt = dict(zip(counters["metric"], counters["value"]))

    if hist.empty:
        st.warning(f"No readings for {patient} yet.")
        return

    # الأحدث بحسب وقت القياس (مش وقت الوصول) عشان الـ late events متبوظش الـ latest
    latest = hist.iloc[-1]
    status = latest["risk_level"]
    age = (pd.Timestamp.now(tz="UTC") - pd.to_datetime(latest["reading_time"], utc=True)).total_seconds()

    # ---------------- All patients strip ----------------
    chips = "".join(f'<div class="chip">{ICONS[r.risk_level]} <b>{r.patient_id}</b>: {r.risk_level}</div>'
                    for r in overview.itertuples())
    st.markdown(f'<div class="strip">{chips}</div>', unsafe_allow_html=True)

    # ---------------- Banner ----------------
    st.markdown(
        f'<div class="banner" style="background:{COLORS[status]}">'
        f'<h2>{ICONS[status]} Patient {patient}: {status}</h2>'
        f'<span>Last reading: {latest["reading_time"]} (UTC) &middot; {int(age)}s ago</span></div>',
        unsafe_allow_html=True)

    if age > 30:
        st.warning(f"⏱️ Data may be stale: last vital reading for {patient} is {int(age)} seconds old.")

    if latest["alert_status"]:
        st.error(f"⚠️ ALERT: Patient {patient} requires clinical review. "
                 f"Risk: {latest['detected_risk']}")

    st.write("")

    # ---------------- Vitals cards ----------------
    c1, c2, c3, c4, c5, c6 = st.columns(6)
    card(c1, "🌡️ Temperature", f"{latest['temperature']} °C",
         level(latest["temperature"], 37.8, 38.5))
    card(c2, "❤️ Heart Rate", f"{latest['heart_rate']} bpm",
         level(latest["heart_rate"], 100, 120))
    card(c3, "🩸 Blood Pressure", f"{latest['systolic_bp']}/{latest['diastolic_bp']}",
         level(latest["systolic_bp"], 130, 150))
    card(c4, "🫁 Oxygen", f"{latest['oxygen_level']} %",
         level(latest["oxygen_level"], 95, 91, low_is_bad=True))

    if nursing.empty:
        card(c5, "😣 Pain", "no report", "None")
        card(c6, "🤢 Nausea", "no report", "None")
    else:
        n_last = nursing.iloc[-1]
        card(c5, "😣 Pain", f"{int(n_last['pain_level'])}/10", level(n_last["pain_level"], 4, 7))
        card(c6, "🤢 Nausea", f"{int(n_last['nausea_level'])}/10", level(n_last["nausea_level"], 4, 7))

    st.write("")

    # ---------------- Charts ----------------
    g1, g2, g3 = st.columns(3)
    with g1:
        chart(hist, "temperature", "Temperature (°C)", 37.8, 38.5)
    with g2:
        chart(hist, "heart_rate", "Heart Rate (bpm)", 100, 120)
    with g3:
        chart(hist, "oxygen_level", "Oxygen Level (%)", 95, 91)

    g4, g5 = st.columns(2)
    with g4:
        chart(nursing, "pain_level", "Pain Level (nursing)", 4, 7, x="recorded_at")
    with g5:
        chart(nursing, "nausea_level", "Nausea Level (nursing)", 4, 7, x="recorded_at")

    # ---------------- Laboratory ----------------
    st.subheader("🧪 Laboratory (latest per test)")
    if labs.empty:
        st.info(f"No laboratory results available for {patient} yet.")
    else:
        labs_view = labs.rename(columns={
            "metric": "Test",
            "value": "Value",
            "unit": "Unit",
            "result_reported_at": "✅ Result (analysis completed & reported)",
        })
        st.dataframe(labs_view, use_container_width=True, hide_index=True)

    # ---------------- Pipeline status ----------------
    st.subheader("⚙️ Pipeline status")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Received", int(cnt.get("received", 0)))
    m2.metric("Accepted", int(cnt.get("accepted", 0)))
    m3.metric("Rejected", int(cnt.get("rejected", 0)))
    m4.metric("Duplicate", int(cnt.get("duplicate", 0)))

    # ---------------- Tables (التلات جداول ظاهرين دايماً مرة واحدة) ----------------
    t1, t2 = st.columns(2)
    with t1:
        st.subheader("🚨 Recent Alerts")
<<<<<<< HEAD
        show_table(alerts)
    with t2:
        st.subheader("🚫 Recent Rejected Events")
        show_table(rejected)
=======
        st.dataframe(alerts, use_container_width=True, hide_index=True, height=TABLE_H)
    with t2:
        st.subheader("🚫 Recent Rejected Events")
        st.dataframe(rejected, use_container_width=True, hide_index=True, height=TABLE_H)
>>>>>>> 60a92950a1bfc31a7a49e368f8d1285da8651484

    st.subheader(f"📋 History: {patient}")
    history_view = (hist.sort_values("reading_time", ascending=False)
                    .drop(columns=["id", "schema_version", "event_type",
                                   "published_at", "stored_at"]))
<<<<<<< HEAD
    show_table(history_view, column_config={
        "event_id": st.column_config.TextColumn(width=150),
        "patient_id": st.column_config.TextColumn(width=75),
        "session_id": st.column_config.TextColumn(width=95),
        "source_id": st.column_config.TextColumn(width=130),
        "reading_time": st.column_config.DatetimeColumn(width=160, format="YYYY-MM-DD HH:mm:ss"),
        "temperature": st.column_config.NumberColumn(width=100),
        "heart_rate": st.column_config.NumberColumn(width=90),
        "systolic_bp": st.column_config.NumberColumn(width=95),
        "diastolic_bp": st.column_config.NumberColumn(width=100),
        "oxygen_level": st.column_config.NumberColumn(width=105),
        "risk_level": st.column_config.TextColumn(width=85),
        "alert_status": st.column_config.CheckboxColumn(width=90),
        "detected_risk": st.column_config.TextColumn(width="large"),
    })
=======
    st.dataframe(history_view, use_container_width=True, hide_index=True, height=TABLE_H)
>>>>>>> 60a92950a1bfc31a7a49e368f8d1285da8651484


live(patient, n_readings)