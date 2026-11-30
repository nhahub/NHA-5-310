-- =====================================================================
--  Chemotherapy Monitoring - DATA WAREHOUSE (star schema, schema "dwh")
--  Idempotent: safe to run many times (the ETL applies it at startup).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS dwh;

-- ---------------------------------------------------------------------
-- ETL control: incremental-load watermarks
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwh.etl_watermark (
    source_table TEXT PRIMARY KEY,
    last_id      BIGINT NOT NULL DEFAULT 0,
    rows_loaded  BIGINT NOT NULL DEFAULT 0,
    last_run_at  TIMESTAMPTZ
);
INSERT INTO dwh.etl_watermark (source_table) VALUES
    ('patient_readings'), ('nursing_reports'), ('lab_results'), ('rejected_events')
ON CONFLICT (source_table) DO NOTHING;

-- =====================================================================
--  DIMENSIONS
-- =====================================================================

-- Calendar dimension (day grain)
CREATE TABLE IF NOT EXISTS dwh.dim_date (
    date_key     INT PRIMARY KEY,            -- yyyymmdd
    full_date    DATE NOT NULL UNIQUE,
    year_num     INT NOT NULL,
    quarter_num  INT NOT NULL,
    month_num    INT NOT NULL,
    month_name   TEXT NOT NULL,
    day_num      INT NOT NULL,
    day_of_week  INT NOT NULL,               -- 1 = Monday ... 7 = Sunday
    day_name     TEXT NOT NULL,
    is_weekend   BOOLEAN NOT NULL
);
INSERT INTO dwh.dim_date (date_key, full_date, year_num, quarter_num, month_num, month_name,
                          day_num, day_of_week, day_name, is_weekend)
SELECT to_char(d, 'YYYYMMDD')::int,
       d::date,
       EXTRACT(year FROM d)::int,
       EXTRACT(quarter FROM d)::int,
       EXTRACT(month FROM d)::int,
       trim(to_char(d, 'Month')),
       EXTRACT(day FROM d)::int,
       EXTRACT(isodow FROM d)::int,
       trim(to_char(d, 'Day')),
       EXTRACT(isodow FROM d) IN (6, 7)
FROM generate_series('2020-01-01'::timestamp, '2040-12-31'::timestamp, '1 day') AS d
ON CONFLICT DO NOTHING;

-- Time-of-day dimension (minute grain)
CREATE TABLE IF NOT EXISTS dwh.dim_time (
    time_key      INT PRIMARY KEY,           -- hhmm  (e.g. 1435)
    hour_24       INT NOT NULL,
    minute_num    INT NOT NULL,
    hour_label    TEXT NOT NULL,
    period_of_day TEXT NOT NULL
);
INSERT INTO dwh.dim_time (time_key, hour_24, minute_num, hour_label, period_of_day)
SELECT h * 100 + m,
       h,
       m,
       lpad(h::text, 2, '0') || ':00',
       CASE WHEN h BETWEEN 5 AND 11 THEN 'Morning'
            WHEN h BETWEEN 12 AND 16 THEN 'Afternoon'
            WHEN h BETWEEN 17 AND 20 THEN 'Evening'
            ELSE 'Night' END
FROM generate_series(0, 23) AS h, generate_series(0, 59) AS m
ON CONFLICT DO NOTHING;

-- Patient / treatment session
CREATE TABLE IF NOT EXISTS dwh.dim_patient (
    patient_key   SERIAL PRIMARY KEY,
    patient_id    VARCHAR(10) NOT NULL,
    session_id    VARCHAR(30) NOT NULL,
    first_seen_at TIMESTAMPTZ,
    last_seen_at  TIMESTAMPTZ,
    UNIQUE (patient_id, session_id)
);

-- Data source (device / nurse station / laboratory)
CREATE TABLE IF NOT EXISTS dwh.dim_source (
    source_key  SERIAL PRIMARY KEY,
    source_id   VARCHAR(30) NOT NULL UNIQUE,
    source_type VARCHAR(30) NOT NULL
);

-- Risk level (shared by vitals, nursing and lab facts)
CREATE TABLE IF NOT EXISTS dwh.dim_risk_level (
    risk_key        SMALLINT PRIMARY KEY,
    risk_level      VARCHAR(10) NOT NULL UNIQUE,
    severity_rank   SMALLINT NOT NULL,
    color_hex       VARCHAR(7) NOT NULL,
    requires_review BOOLEAN NOT NULL
);
INSERT INTO dwh.dim_risk_level (risk_key, risk_level, severity_rank, color_hex, requires_review) VALUES
    (1, 'Normal',   1, '#22c55e', FALSE),
    (2, 'Warning',  2, '#f59e0b', FALSE),
    (3, 'Critical', 3, '#ef4444', TRUE)
ON CONFLICT (risk_key) DO NOTHING;

-- Laboratory test catalogue (reference thresholds used to flag results)
CREATE TABLE IF NOT EXISTS dwh.dim_lab_test (
    test_key       SERIAL PRIMARY KEY,
    metric         VARCHAR(10) NOT NULL UNIQUE,
    test_name      VARCHAR(60) NOT NULL,
    unit           VARCHAR(20) NOT NULL,
    warning_below  NUMERIC(10,2) NOT NULL,   -- below this value: Warning
    critical_below NUMERIC(10,2) NOT NULL    -- below this value: Critical
);
INSERT INTO dwh.dim_lab_test (metric, test_name, unit, warning_below, critical_below) VALUES
    ('ANC', 'Absolute Neutrophil Count', 'cells/uL', 1500, 1000),
    ('WBC', 'White Blood Cell Count',    '10^3/uL',  4.0,  2.0),
    ('HGB', 'Hemoglobin',                'g/dL',     12.0, 9.0),
    ('PLT', 'Platelet Count',            '10^3/uL',  150,  50)
ON CONFLICT (metric) DO NOTHING;

-- Rejection reasons
CREATE TABLE IF NOT EXISTS dwh.dim_rejection_reason (
    reason_key  SERIAL PRIMARY KEY,
    reason_code VARCHAR(60) NOT NULL UNIQUE,
    category    VARCHAR(30) NOT NULL
);

-- =====================================================================
--  FACTS
-- =====================================================================

-- Vital signs: 1 row per accepted vital reading
CREATE TABLE IF NOT EXISTS dwh.fact_vitals (
    vital_key            BIGSERIAL PRIMARY KEY,
    src_row_id           BIGINT NOT NULL UNIQUE,            -- patient_readings.id
    event_id             VARCHAR(36) NOT NULL UNIQUE,       -- degenerate dimension
    date_key             INT      NOT NULL REFERENCES dwh.dim_date (date_key),
    time_key             INT      NOT NULL REFERENCES dwh.dim_time (time_key),
    patient_key          INT      NOT NULL REFERENCES dwh.dim_patient (patient_key),
    source_key           INT      NOT NULL REFERENCES dwh.dim_source (source_key),
    risk_key             SMALLINT NOT NULL REFERENCES dwh.dim_risk_level (risk_key),
    reading_time         TIMESTAMPTZ NOT NULL,
    published_at         TIMESTAMPTZ,
    stored_at            TIMESTAMPTZ,
    temperature          NUMERIC(4,1),
    heart_rate           INT,
    systolic_bp          INT,
    diastolic_bp         INT,
    oxygen_level         INT,
    pulse_pressure       INT,
    is_alert             BOOLEAN NOT NULL DEFAULT FALSE,
    is_high_temp         BOOLEAN,
    is_high_hr           BOOLEAN,
    is_low_oxygen        BOOLEAN,
    is_late              BOOLEAN,
    pipeline_latency_sec NUMERIC(10,2),    -- stored_at   - published_at
    event_delay_sec      NUMERIC(10,2)     -- published_at - reading_time
);
CREATE INDEX IF NOT EXISTS idx_fv_patient_time ON dwh.fact_vitals (patient_key, reading_time DESC);
CREATE INDEX IF NOT EXISTS idx_fv_time         ON dwh.fact_vitals (reading_time);
CREATE INDEX IF NOT EXISTS idx_fv_date         ON dwh.fact_vitals (date_key);
CREATE INDEX IF NOT EXISTS idx_fv_risk         ON dwh.fact_vitals (risk_key);

-- Nursing reports: 1 row per accepted nursing report
CREATE TABLE IF NOT EXISTS dwh.fact_nursing (
    nursing_key          BIGSERIAL PRIMARY KEY,
    src_row_id           BIGINT NOT NULL UNIQUE,            -- nursing_reports.id
    event_id             VARCHAR(36) NOT NULL UNIQUE,
    date_key             INT      NOT NULL REFERENCES dwh.dim_date (date_key),
    time_key             INT      NOT NULL REFERENCES dwh.dim_time (time_key),
    patient_key          INT      NOT NULL REFERENCES dwh.dim_patient (patient_key),
    source_key           INT      NOT NULL REFERENCES dwh.dim_source (source_key),
    risk_key             SMALLINT NOT NULL REFERENCES dwh.dim_risk_level (risk_key),
    recorded_at          TIMESTAMPTZ NOT NULL,
    published_at         TIMESTAMPTZ,
    stored_at            TIMESTAMPTZ,
    pain_level           INT,
    nausea_level         INT,
    max_symptom_score    INT,
    is_late              BOOLEAN,
    pipeline_latency_sec NUMERIC(10,2),
    event_delay_sec      NUMERIC(10,2)
);
CREATE INDEX IF NOT EXISTS idx_fn_patient_time ON dwh.fact_nursing (patient_key, recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_fn_date         ON dwh.fact_nursing (date_key);

-- Laboratory results: 1 row per accepted lab result
CREATE TABLE IF NOT EXISTS dwh.fact_labs (
    lab_key              BIGSERIAL PRIMARY KEY,
    src_row_id           BIGINT NOT NULL UNIQUE,            -- lab_results.id
    event_id             VARCHAR(36) NOT NULL UNIQUE,
    date_key             INT      NOT NULL REFERENCES dwh.dim_date (date_key),
    time_key             INT      NOT NULL REFERENCES dwh.dim_time (time_key),
    patient_key          INT      NOT NULL REFERENCES dwh.dim_patient (patient_key),
    source_key           INT      NOT NULL REFERENCES dwh.dim_source (source_key),
    test_key             INT      NOT NULL REFERENCES dwh.dim_lab_test (test_key),
    risk_key             SMALLINT NOT NULL REFERENCES dwh.dim_risk_level (risk_key),
    result_reported_at   TIMESTAMPTZ NOT NULL,              -- when the analysis was completed & reported
    published_at         TIMESTAMPTZ,
    stored_at            TIMESTAMPTZ,
    lab_value            NUMERIC(10,2),
    is_abnormal          BOOLEAN,
    pipeline_latency_sec NUMERIC(10,2)
);
CREATE INDEX IF NOT EXISTS idx_fl_patient_test ON dwh.fact_labs (patient_key, test_key, result_reported_at DESC);
CREATE INDEX IF NOT EXISTS idx_fl_date         ON dwh.fact_labs (date_key);

-- Rejected events: 1 row per rejected message
CREATE TABLE IF NOT EXISTS dwh.fact_rejected_events (
    rejection_key BIGSERIAL PRIMARY KEY,
    src_row_id    BIGINT NOT NULL UNIQUE,                   -- rejected_events.id
    date_key      INT NOT NULL REFERENCES dwh.dim_date (date_key),
    time_key      INT NOT NULL REFERENCES dwh.dim_time (time_key),
    reason_key    INT NOT NULL REFERENCES dwh.dim_rejection_reason (reason_key),
    received_at   TIMESTAMPTZ NOT NULL,
    raw_message   TEXT
);
CREATE INDEX IF NOT EXISTS idx_fr_date   ON dwh.fact_rejected_events (date_key);
CREATE INDEX IF NOT EXISTS idx_fr_reason ON dwh.fact_rejected_events (reason_key);

-- Periodic snapshot of pipeline counters (one row each time the counters change)
CREATE TABLE IF NOT EXISTS dwh.fact_pipeline_throughput (
    snapshot_key    BIGSERIAL PRIMARY KEY,
    snapshot_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    received        BIGINT NOT NULL,
    accepted        BIGINT NOT NULL,
    rejected        BIGINT NOT NULL,
    duplicate_count BIGINT NOT NULL
);

-- =====================================================================
--  ANALYTICAL VIEWS (data marts)
-- =====================================================================
DROP VIEW IF EXISTS dwh.vw_executive_kpis             CASCADE;
DROP VIEW IF EXISTS dwh.vw_pipeline_throughput        CASCADE;
DROP VIEW IF EXISTS dwh.vw_hourly_pipeline_performance CASCADE;
DROP VIEW IF EXISTS dwh.vw_data_quality               CASCADE;
DROP VIEW IF EXISTS dwh.vw_symptom_summary            CASCADE;
DROP VIEW IF EXISTS dwh.vw_nursing_enriched           CASCADE;
DROP VIEW IF EXISTS dwh.vw_lab_summary                CASCADE;
DROP VIEW IF EXISTS dwh.vw_labs_enriched              CASCADE;
DROP VIEW IF EXISTS dwh.vw_daily_risk_summary         CASCADE;
DROP VIEW IF EXISTS dwh.vw_patient_risk_summary       CASCADE;
DROP VIEW IF EXISTS dwh.vw_patient_hourly_vitals      CASCADE;
DROP VIEW IF EXISTS dwh.vw_vitals_enriched            CASCADE;

-- Base denormalised view: one row per vital reading with all attributes
CREATE VIEW dwh.vw_vitals_enriched AS
SELECT f.vital_key, f.event_id,
       p.patient_id, p.session_id, src.source_id AS device_id,
       d.full_date, d.day_name, d.is_weekend, t.hour_24, t.period_of_day,
       f.reading_time, f.published_at, f.stored_at,
       f.temperature, f.heart_rate, f.systolic_bp, f.diastolic_bp, f.oxygen_level, f.pulse_pressure,
       r.risk_level, r.severity_rank,
       f.is_alert, f.is_high_temp, f.is_high_hr, f.is_low_oxygen, f.is_late,
       f.pipeline_latency_sec, f.event_delay_sec
FROM dwh.fact_vitals f
JOIN dwh.dim_patient    p   ON p.patient_key = f.patient_key
JOIN dwh.dim_source     src ON src.source_key = f.source_key
JOIN dwh.dim_date       d   ON d.date_key = f.date_key
JOIN dwh.dim_time       t   ON t.time_key = f.time_key
JOIN dwh.dim_risk_level r   ON r.risk_key = f.risk_key;

-- Hourly vitals profile per patient
CREATE VIEW dwh.vw_patient_hourly_vitals AS
SELECT patient_id,
       date_trunc('hour', reading_time) AS hour_start,
       count(*)                          AS readings,
       round(avg(temperature), 2)        AS avg_temperature,
       max(temperature)                  AS max_temperature,
       round(avg(heart_rate), 1)         AS avg_heart_rate,
       max(heart_rate)                   AS max_heart_rate,
       round(avg(oxygen_level), 1)       AS avg_oxygen,
       min(oxygen_level)                 AS min_oxygen,
       count(*) FILTER (WHERE risk_level = 'Warning')  AS warning_readings,
       count(*) FILTER (WHERE risk_level = 'Critical') AS critical_readings
FROM dwh.vw_vitals_enriched
GROUP BY patient_id, date_trunc('hour', reading_time);

-- Risk profile per patient
CREATE VIEW dwh.vw_patient_risk_summary AS
SELECT patient_id,
       count(*) AS readings,
       count(*) FILTER (WHERE risk_level = 'Normal')   AS normal_readings,
       count(*) FILTER (WHERE risk_level = 'Warning')  AS warning_readings,
       count(*) FILTER (WHERE risk_level = 'Critical') AS critical_readings,
       round(100.0 * count(*) FILTER (WHERE risk_level = 'Critical') / count(*), 2) AS critical_pct,
       round(avg(temperature), 2)  AS avg_temperature,
       round(avg(heart_rate), 1)   AS avg_heart_rate,
       round(avg(oxygen_level), 1) AS avg_oxygen,
       max(reading_time)           AS last_reading_time
FROM dwh.vw_vitals_enriched
GROUP BY patient_id;

-- Daily risk distribution
CREATE VIEW dwh.vw_daily_risk_summary AS
SELECT full_date, day_name, risk_level,
       count(*)                           AS readings,
       count(DISTINCT patient_id)         AS patients,
       round(avg(temperature), 2)         AS avg_temperature,
       round(avg(heart_rate), 1)          AS avg_heart_rate,
       round(avg(oxygen_level), 1)        AS avg_oxygen
FROM dwh.vw_vitals_enriched
GROUP BY full_date, day_name, risk_level;

-- Lab results enriched
CREATE VIEW dwh.vw_labs_enriched AS
SELECT f.lab_key, f.event_id, p.patient_id, lt.metric, lt.test_name, lt.unit,
       f.lab_value, lt.warning_below, lt.critical_below,
       r.risk_level, f.is_abnormal, f.result_reported_at, d.full_date,
       f.pipeline_latency_sec
FROM dwh.fact_labs f
JOIN dwh.dim_patient    p  ON p.patient_key = f.patient_key
JOIN dwh.dim_lab_test   lt ON lt.test_key = f.test_key
JOIN dwh.dim_risk_level r  ON r.risk_key = f.risk_key
JOIN dwh.dim_date       d  ON d.date_key = f.date_key;

CREATE VIEW dwh.vw_lab_summary AS
SELECT patient_id, metric, test_name, unit,
       count(*)                          AS results,
       round(avg(lab_value), 2)          AS avg_value,
       min(lab_value)                    AS min_value,
       max(lab_value)                    AS max_value,
       count(*) FILTER (WHERE is_abnormal) AS abnormal_results,
       round(100.0 * count(*) FILTER (WHERE is_abnormal) / count(*), 2) AS abnormal_pct,
       max(result_reported_at)           AS latest_result_time
FROM dwh.vw_labs_enriched
GROUP BY patient_id, metric, test_name, unit;

-- Nursing symptoms
CREATE VIEW dwh.vw_nursing_enriched AS
SELECT f.nursing_key, f.event_id, p.patient_id, f.recorded_at, d.full_date,
       f.pain_level, f.nausea_level, f.max_symptom_score, r.risk_level, f.is_late
FROM dwh.fact_nursing f
JOIN dwh.dim_patient    p ON p.patient_key = f.patient_key
JOIN dwh.dim_date       d ON d.date_key = f.date_key
JOIN dwh.dim_risk_level r ON r.risk_key = f.risk_key;

CREATE VIEW dwh.vw_symptom_summary AS
SELECT patient_id, full_date,
       count(*)                     AS reports,
       round(avg(pain_level), 2)    AS avg_pain,
       max(pain_level)              AS max_pain,
       round(avg(nausea_level), 2)  AS avg_nausea,
       max(nausea_level)            AS max_nausea
FROM dwh.vw_nursing_enriched
GROUP BY patient_id, full_date;

-- Data quality: why events were rejected
CREATE VIEW dwh.vw_data_quality AS
SELECT rr.category, rr.reason_code,
       count(*)               AS rejected_count,
       min(f.received_at)     AS first_seen,
       max(f.received_at)     AS last_seen,
       round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS share_pct
FROM dwh.fact_rejected_events f
JOIN dwh.dim_rejection_reason rr ON rr.reason_key = f.reason_key
GROUP BY rr.category, rr.reason_code;

-- Pipeline performance per hour (latency, late events)
CREATE VIEW dwh.vw_hourly_pipeline_performance AS
SELECT date_trunc('hour', reading_time) AS hour_start,
       count(*)                          AS events,
       round(avg(pipeline_latency_sec), 2) AS avg_latency_sec,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY pipeline_latency_sec))::numeric, 2) AS p95_latency_sec,
       max(pipeline_latency_sec)         AS max_latency_sec,
       count(*) FILTER (WHERE is_late)   AS late_events,
       round(100.0 * count(*) FILTER (WHERE is_late) / count(*), 2) AS late_pct
FROM dwh.fact_vitals
GROUP BY date_trunc('hour', reading_time);

-- Throughput over time (cumulative counters + deltas between snapshots)
CREATE VIEW dwh.vw_pipeline_throughput AS
SELECT snapshot_at, received, accepted, rejected, duplicate_count,
       received        - LAG(received)        OVER w AS received_delta,
       accepted        - LAG(accepted)        OVER w AS accepted_delta,
       rejected        - LAG(rejected)        OVER w AS rejected_delta,
       duplicate_count - LAG(duplicate_count) OVER w AS duplicate_delta
FROM dwh.fact_pipeline_throughput
WINDOW w AS (ORDER BY snapshot_key);

-- One-row KPI summary
CREATE VIEW dwh.vw_executive_kpis AS
SELECT
    (SELECT count(DISTINCT patient_id) FROM dwh.dim_patient)                   AS patients,
    (SELECT count(*) FROM dwh.fact_vitals)                                     AS vital_readings,
    (SELECT count(*) FROM dwh.fact_nursing)                                    AS nursing_reports,
    (SELECT count(*) FROM dwh.fact_labs)                                       AS lab_results,
    (SELECT count(*) FROM dwh.fact_vitals WHERE is_alert)                      AS critical_alerts,
    (SELECT round(100.0 * count(*) FILTER (WHERE is_alert) / NULLIF(count(*), 0), 2)
       FROM dwh.fact_vitals)                                                   AS critical_rate_pct,
    (SELECT round(avg(pipeline_latency_sec), 2) FROM dwh.fact_vitals)          AS avg_latency_sec,
    (SELECT round((percentile_cont(0.95) WITHIN GROUP (ORDER BY pipeline_latency_sec))::numeric, 2)
       FROM dwh.fact_vitals)                                                   AS p95_latency_sec,
    (SELECT round(100.0 * count(*) FILTER (WHERE is_late) / NULLIF(count(*), 0), 2)
       FROM dwh.fact_vitals)                                                   AS late_event_rate_pct,
    (SELECT round(100.0 * count(*) FILTER (WHERE is_abnormal) / NULLIF(count(*), 0), 2)
       FROM dwh.fact_labs)                                                     AS abnormal_lab_rate_pct,
    (SELECT count(*) FROM dwh.fact_rejected_events)                            AS rejected_events;