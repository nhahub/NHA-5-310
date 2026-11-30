-- ========== الجداول الأساسية ==========
CREATE TABLE IF NOT EXISTS patient_readings (   -- vitals من الأجهزة
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(36) NOT NULL UNIQUE,
    schema_version INT NOT NULL,
    event_type VARCHAR(20) NOT NULL,
    patient_id VARCHAR(10) NOT NULL,
    session_id VARCHAR(30) NOT NULL,
    source_id VARCHAR(30),
    reading_time TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    stored_at TIMESTAMPTZ DEFAULT now(),
    temperature NUMERIC(4,1),
    heart_rate INT,
    systolic_bp INT,
    diastolic_bp INT,
    oxygen_level INT,
    risk_level VARCHAR(10) NOT NULL,
    alert_status BOOLEAN DEFAULT FALSE,
    detected_risk TEXT
);
CREATE INDEX IF NOT EXISTS idx_patient_time ON patient_readings (patient_id, reading_time DESC);
CREATE INDEX IF NOT EXISTS idx_session ON patient_readings (session_id);

CREATE TABLE IF NOT EXISTS nursing_reports (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(36) NOT NULL UNIQUE,
    schema_version INT NOT NULL,
    patient_id VARCHAR(10) NOT NULL,
    session_id VARCHAR(30) NOT NULL,
    source_id VARCHAR(30),
    recorded_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    stored_at TIMESTAMPTZ DEFAULT now(),
    pain_level INT,
    nausea_level INT
);
CREATE INDEX IF NOT EXISTS idx_nursing_time ON nursing_reports (patient_id, recorded_at DESC);

CREATE TABLE IF NOT EXISTS lab_results (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(36) NOT NULL UNIQUE,
    schema_version INT NOT NULL,
    patient_id VARCHAR(10) NOT NULL,
    session_id VARCHAR(30) NOT NULL,
    source_id VARCHAR(30),
    metric VARCHAR(10) NOT NULL,
    value NUMERIC(10,2),
    unit VARCHAR(20),
    result_reported_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    stored_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_lab_time ON lab_results (patient_id, metric, result_reported_at DESC);

CREATE TABLE IF NOT EXISTS rejected_events (
    id SERIAL PRIMARY KEY,
    received_at TIMESTAMPTZ DEFAULT now(),
    patient_id TEXT,
    event_type TEXT,
    reason TEXT NOT NULL,
    raw_message TEXT
);

CREATE TABLE IF NOT EXISTS pipeline_counters (
    metric VARCHAR(30) PRIMARY KEY,
    value BIGINT NOT NULL DEFAULT 0
);

-- ========== جداول staging (Spark بيكتب فيها وبعدين بينقل بـ ON CONFLICT) ==========
CREATE TABLE IF NOT EXISTS stg_vitals (
    event_id VARCHAR(36), schema_version INT, event_type VARCHAR(20),
    patient_id VARCHAR(10), session_id VARCHAR(30), source_id VARCHAR(30),
    reading_time TIMESTAMPTZ, published_at TIMESTAMPTZ,
    temperature NUMERIC(4,1), heart_rate INT, systolic_bp INT, diastolic_bp INT,
    oxygen_level INT, risk_level VARCHAR(10), alert_status BOOLEAN, detected_risk TEXT
);

CREATE TABLE IF NOT EXISTS stg_nursing (
    event_id VARCHAR(36), schema_version INT,
    patient_id VARCHAR(10), session_id VARCHAR(30), source_id VARCHAR(30),
    recorded_at TIMESTAMPTZ, published_at TIMESTAMPTZ,
    pain_level INT, nausea_level INT
);

CREATE TABLE IF NOT EXISTS stg_labs (
    event_id VARCHAR(36), schema_version INT,
    patient_id VARCHAR(10), session_id VARCHAR(30), source_id VARCHAR(30),
    metric VARCHAR(10), value NUMERIC(10,2), unit VARCHAR(20),
    result_reported_at TIMESTAMPTZ, published_at TIMESTAMPTZ
);