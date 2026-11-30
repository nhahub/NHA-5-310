#  Chemotherapy Patient Remote Monitoring & Anomaly Alerting System

An end-to-end real-time data engineering and analytics platform designed to monitor chemotherapy patients' vital signs, laboratory results, and nursing symptom reports in real time, detect clinical anomalies, and provide both live operational alerts and historical Data Warehouse insights.

---

##  System Architecture

1. **Data Ingestion (Apache Kafka):** Streams real-time patient telemetry (vital signs, lab tests, and nursing assessments) into Kafka topics.
2. **Stream Processing & Data Quality (Apache Spark Structured Streaming):**
   - Validates incoming events against clinical and structural rules.
   - Routes invalid or malformed records (e.g., `unknown_patient`, `invalid_heart_rate`, `bad_timestamp`) to a dedicated `rejected_events` table for auditing without interrupting the pipeline.
   - Classifies patient status into `Normal`, `Warning`, or `Critical` in real time.
3. **Operational Storage (PostgreSQL):** Stores validated live events and rejected records with low-latency writes.
4. **Data Warehouse & Incremental ETL (`dwh` Star Schema):**
   - Dimensional modeling (`dim_patient`, `dim_date`, `dim_time`, `dim_risk_level`, `dim_lab_test`, `dim_rejection_reason`, `dim_source`) and Fact tables (`fact_vitals`, `fact_labs`, `fact_nursing`, `fact_rejected_events`, `fact_pipeline_throughput`).
   - Watermark-based incremental ETL with full reconciliation checks (`source_rows` vs. `warehouse_rows`).
5. **Visualization & BI:**
   - **Streamlit Live App:** Real-time patient monitoring screen + interactive Data Warehouse & pipeline reconciliation analytics.
   - **Power BI Dashboard:** 5-page executive and clinical report (`Risk Overview`, `Vitals`, `Symptoms`, `Pipeline`, `Laboratory`).

---

##  Tech Stack

- **Streaming & Processing:** Apache Kafka, Apache Spark (PySpark 3.5.1)
- **Database & DWH:** PostgreSQL 15, Star Schema SQL, Python ETL
- **Containerization:** Docker & Docker Compose
- **Visualization:** Streamlit, Plotly, Power BI Desktop

---

##  Quick Start

1. **Start all services:**
   ```bash
   docker compose up -d