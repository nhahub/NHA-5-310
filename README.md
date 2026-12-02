# Real-Time Chemotherapy Patient Monitoring Pipeline

An in-hospital chemotherapy monitoring prototype built for the DEPI Data Engineering track. Synthetic device, nursing and laboratory events are streamed through Kafka, validated by Spark Structured Streaming, stored in PostgreSQL, shown on a live Streamlit dashboard, and loaded into a star-schema data warehouse for historical analysis in Streamlit and Power BI.

> **Scope note:** all data is synthetic. The system raises rule-based demonstration alerts for clinician review. It does not provide diagnoses or calculate doses.

---

## 1. Architecture

```
                       ┌──────────────────────────────────────────────┐
                       │                  Docker                      │
 producer.py ──► Kafka ──► Spark Structured Streaming ──► PostgreSQL     │
 (synthetic     (topic:      validation, de-duplication,    public.*     │
  events)       patient_      event-time handling,             │         │
                vitals)       risk classification              │         │
                       │                                      ▼         │
                       │                              ETL (dwh/etl.py)  │
                       │                           every 10 s, incremental
                       │                                      │         │
                       │                                      ▼         │
                       │                              Data warehouse    │
                       │                              dwh.* (star schema)
                       └──────────────────────────────────────────────┘
                                   │                        │
                                   ▼                        ▼
                      Streamlit live dashboard      Streamlit "Analytics" page
                      (app.py, reads public.*)      Power BI (reads dwh.*)
```

| Layer | Technology | Responsibility |
|---|---|---|
| Simulation | Python (`producer.py`) | Generates vitals, nursing reports and lab results, plus ~5% invalid, ~3% duplicate and ~3% late events |
| Ingestion | Apache Kafka | Topic `patient_vitals`, keyed by patient ID |
| Processing | Spark Structured Streaming | Schema/range/unit/timestamp validation, rejection with reason codes, idempotent loading, risk classification, counters |
| Operational store | PostgreSQL 15 (`public` schema) | Accepted events, rejected events, pipeline counters |
| Warehouse | PostgreSQL (`dwh` schema) | Star schema: 7 dimensions, 5 fact tables, 12 analytical views |
| ETL | Python (`dwh/etl.py`) | Watermark-based incremental load, runs every 10 seconds |
| Live dashboard | Streamlit + Plotly | Real-time vitals, alerts, labs, pipeline status |
| Analytics | Streamlit page + Power BI | Historical analysis on the warehouse |

---

## 2. Repository structure

```
.
├── docker-compose.yml          # Zookeeper, Kafka, PostgreSQL, Spark, ETL
├── producer.py                 # Synthetic event generator
├── app.py                      # Live Streamlit dashboard
├── pages/
│   └── 1_Analytics.py          # Streamlit analytics page (reads the warehouse)
├── .streamlit/
│   └── config.toml             # Dark theme
├── db/
│   └── init.sql                # Operational schema (runs on first start)
├── spark/
│   └── spark_streaming_job.py  # Streaming job
├── dwh/
│   ├── schema.sql              # Warehouse DDL (idempotent)
│   ├── etl.py                  # Incremental ETL
│   └── analysis_queries.sql    # Example analytical queries
└── powerbi/
    ├── Patient Monitoring.pbix # Power BI report (5 pages)
    └── powerbi_theme.json      # Dark theme used by the report
```

---

## 3. Prerequisites

- Docker Desktop (Compose v2)
- Python 3.10 or newer
- Power BI Desktop (optional, for the Power BI report)
- Free ports: `2181`, `9092`, `5432`, `8501`

Python packages for the host machine:

```powershell
python -m venv venv
venv\Scripts\activate
pip install -U streamlit kafka-python psycopg2-binary pandas plotly
```

---

## 4. Setup and run

Run every command from the project folder. Use a separate terminal for each long-running process.

### 4.1 Start the infrastructure (once)

```powershell
docker compose down -v      # first time, or whenever the schema changed
docker compose up -d
docker compose ps           # wait ~30 s until postgres and kafka are running
```

This also starts the `etl` container, which creates the `dwh` schema and starts loading every 10 seconds.

### 4.2 Terminal 1: Spark streaming job

```powershell
docker compose exec spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 /app/spark_streaming_job.py
```

The first run downloads the packages (1 to 2 minutes). Wait for lines like `Batch N: received=... accepted=... rejected=... duplicate=...`.

### 4.3 Terminal 2: producer

```powershell
venv\Scripts\activate
python producer.py
```

Optional: `$env:SEED=42` before starting makes the generated data reproducible.

### 4.4 Terminal 3: dashboard

```powershell
venv\Scripts\activate
streamlit run app.py
```

Open `http://localhost:8501`. The sidebar has two pages: the live dashboard (`app`) and `Analytics`.

### 4.5 Check the ETL

```powershell
docker compose logs -f etl
```

Expected output: `Warehouse schema is up to date`, then `Loaded: patient_readings=..., nursing_reports=...`.

### 4.6 Stop

Press `Ctrl+C` in each terminal, then:

```powershell
docker compose down          # keep the data
docker compose down -v       # also delete the data
```

---

## 5. Data model

### 5.1 Event types

| Event | Fields |
|---|---|
| `vital` | temperature, heart rate, blood pressure (systolic/diastolic), oxygen level |
| `nursing` | pain level (0-10), nausea level (0-10) |
| `lab` | metric (ANC, WBC, HGB, PLT), value, unit, `result_reported_at` (time the analysis was completed and reported) |

Every event carries: `event_id`, `schema_version`, `event_type`, `patient_id`, `session_id`, `source_id`, `timestamp`, `published_at`.

### 5.2 Validation and rejection reasons

Spark tags each message with a reason (null means valid). Rejected messages are stored with their raw payload in `rejected_events`.

| Category | Reason codes |
|---|---|
| Structure | `malformed_json`, `missing_event_id`, `missing_patient_or_session`, `unsupported_schema`, `unknown_event_type` |
| Identity | `unknown_patient`, `unknown_session` |
| Timestamp | `bad_timestamp`, `bad_lab_timestamp` |
| Vital signs | `invalid_temperature`, `invalid_heart_rate`, `invalid_oxygen`, `invalid_blood_pressure` |
| Nursing | `invalid_pain`, `invalid_nausea` |
| Laboratory | `unknown_lab_metric`, `invalid_unit`, `invalid_lab_value` |

Duplicates are detected by `event_id` (`ON CONFLICT DO NOTHING`) and counted. Late events are kept in history and never replace newer readings on the dashboard (the latest reading is chosen by measurement time, not arrival time).

### 5.3 Risk rules (vital signs)

| Level | Condition |
|---|---|
| Critical | temperature ≥ 38.5 °C, or heart rate ≥ 120 bpm, or oxygen ≤ 91 % |
| Warning | temperature ≥ 37.8 °C, or heart rate ≥ 100 bpm, or oxygen ≤ 95 % |
| Normal | otherwise |

Nursing scores: Warning from 4, Critical from 7 (pain and nausea).
Laboratory flags (below the value = Warning / Critical): ANC 1500 / 1000, WBC 4.0 / 2.0, HGB 12.0 / 9.0, PLT 150 / 50.

### 5.4 Operational tables (`public`)

`patient_readings`, `nursing_reports`, `lab_results`, `rejected_events`, `pipeline_counters`, plus staging tables `stg_vitals`, `stg_nursing`, `stg_labs`.

### 5.5 Data warehouse (`dwh`)

Star schema, loaded incrementally by `dwh/etl.py`.

| Type | Tables |
|---|---|
| Dimensions | `dim_date`, `dim_time` (minute grain), `dim_patient`, `dim_source`, `dim_risk_level`, `dim_lab_test`, `dim_rejection_reason` |
| Facts | `fact_vitals`, `fact_nursing`, `fact_labs`, `fact_rejected_events`, `fact_pipeline_throughput` |
| Views | `vw_vitals_enriched`, `vw_patient_hourly_vitals`, `vw_patient_risk_summary`, `vw_daily_risk_summary`, `vw_labs_enriched`, `vw_lab_summary`, `vw_nursing_enriched`, `vw_symptom_summary`, `vw_data_quality`, `vw_hourly_pipeline_performance`, `vw_pipeline_throughput`, `vw_executive_kpis` |

Derived measures: pulse pressure, threshold flags (`is_high_temp`, `is_high_hr`, `is_low_oxygen`), `pipeline_latency_sec` (stored minus published), `event_delay_sec` and `is_late` (delay above 60 seconds), `is_abnormal` for labs.

ETL commands:

```powershell
python dwh\etl.py --once       # one cycle
python dwh\etl.py --rebuild    # empty facts and reload everything
```

Example analytical queries are in `dwh/analysis_queries.sql`:

```powershell
docker compose exec -T postgres psql -U monitor -d patients < dwh/analysis_queries.sql
```

---

## 6. Dashboards

### 6.1 Streamlit live dashboard (`app.py`)

Patient selector, status banner with data-freshness warning, vitals and nursing cards, trend charts with warning/critical thresholds, latest laboratory result per test (with the result time), pipeline counters, recent alerts, recent rejected events and patient history. The live section refreshes every 5 seconds without reloading the page.

### 6.2 Streamlit Analytics page (`pages/1_Analytics.py`)

Reads only the warehouse. Tabs: risk overview, vitals, laboratory, symptoms, pipeline and data quality (including operational-vs-warehouse reconciliation), and a data explorer with CSV download.

### 6.3 Power BI report

1. Open Power BI Desktop and choose **Get data → PostgreSQL**.
2. Server `localhost:5432`, database `patients`, mode **Import**.
3. Select the `dwh` views listed above (and `dim_patient` if you want a patient dimension).
4. Open `powerbi/Patient Monitoring.pbix`, or load `powerbi_theme.json` through **View → Themes → Browse for themes** in a new report.
5. Press **Home → Refresh** to load fresh data.

Report pages: Risk Overview, Vitals, Symptoms, Pipeline, Laboratory. The patient slicer filters all pages through relationships from `vw_patient_risk_summary[patient_id]`.

---

## 7. Testing and evidence

| Scenario | How to verify |
|---|---|
| Invalid, missing and malformed events | Streamlit: "Recent Rejected Events" and the Pipeline page in Power BI; table `rejected_events` |
| Duplicate events | Counter `duplicate` in "Pipeline status"; unique `event_id` in `patient_readings` |
| Late events | Analytics → Pipeline tab (late-event percentage); `fact_vitals.is_late` |
| Message reconciliation | Analytics → Pipeline tab → reconciliation table (`not_yet_loaded` should be 0) and query 11 in `analysis_queries.sql` |
| Pipeline latency | `vw_hourly_pipeline_performance`; Power BI "Pipeline Latency" chart |
| Spark recovery | Stop and restart the Spark job while the producer runs; compare counters afterwards |
| Reproducible data | Start the producer with the `SEED` environment variable |

---

## 8. Troubleshooting

| Problem | Fix |
|---|---|
| Dashboard shows "No data yet" | Start the Spark job and the producer, wait a few seconds |
| Spark job fails because of the checkpoint | `docker compose exec spark rm -rf /tmp/checkpoint` |
| Errors about missing columns after changing `init.sql` | `docker compose down -v`, then `up -d` (the init script only runs on a fresh volume) |
| Analytics page says the warehouse is not available | Check `docker compose logs etl`; make sure the `etl` container is running |
| Power BI shows old data | **Home → Refresh** (Import mode does not update by itself) |
| `st.fragment` error | `pip install -U streamlit` (version 1.37 or newer) |

---

## 9. Limitations

- Synthetic data only; thresholds are demonstration values, not clinical guidance.
- The ETL assumes a single Spark writer; a small overlap window protects against out-of-order commits from parallel JDBC writes.
- Power BI uses Import mode, so it needs a manual or scheduled refresh.
- Credentials in the code (`monitor` / `monitor123`) are for a local demo only and must not be reused anywhere else.
- Review forms, dose-change history and appointment scheduling from the original plan are not part of the current implementation.