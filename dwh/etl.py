"""
Incremental ETL: operational tables (public.*)  ->  data warehouse (dwh.*)

Usage
-----
  python etl.py              # run forever, one cycle every ETL_INTERVAL seconds
  python etl.py --once       # run a single cycle and exit
  python etl.py --rebuild    # empty all fact tables, reset watermarks, reload everything

Design
------
* Watermark per source table (dwh.etl_watermark) -> only new rows are processed.
* A small overlap window (OVERLAP ids) is re-scanned each cycle to catch rows that were
  committed out of order (Spark writes rejected events from parallel JDBC connections).
  Facts have UNIQUE(src_row_id) + ON CONFLICT DO NOTHING, so re-scanning is harmless.
* Dimensions are loaded/updated before the facts that reference them.
* Every cycle runs in ONE transaction: either everything is loaded or nothing is.
"""
import argparse
import logging
import os
import sys
import time
from pathlib import Path

import psycopg2

DB = dict(
    host=os.getenv("DB_HOST", "localhost"),
    port=int(os.getenv("DB_PORT", "5432")),
    dbname=os.getenv("DB_NAME", "patients"),
    user=os.getenv("DB_USER", "monitor"),
    password=os.getenv("DB_PASSWORD", "monitor123"),
)
INTERVAL = int(os.getenv("ETL_INTERVAL", "10"))
OVERLAP = 500
LATE_THRESHOLD_SEC = 60
SCHEMA_FILE = Path(__file__).with_name("schema.sql")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [ETL] %(message)s",
                    datefmt="%H:%M:%S", stream=sys.stdout)
log = logging.getLogger("etl")

# ---------------------------------------------------------------------------
# Dimension loaders (templates: {src} source table, {ts} event-time column, {stype} source type)
# ---------------------------------------------------------------------------
SQL_DIM_PATIENT = """
INSERT INTO dwh.dim_patient (patient_id, session_id, first_seen_at, last_seen_at)
SELECT patient_id, session_id, MIN({ts}), MAX({ts})
FROM public.{src}
WHERE id > %(from_id)s AND id <= %(max_id)s
GROUP BY patient_id, session_id
ON CONFLICT (patient_id, session_id) DO UPDATE
SET first_seen_at = LEAST(dwh.dim_patient.first_seen_at, EXCLUDED.first_seen_at),
    last_seen_at  = GREATEST(dwh.dim_patient.last_seen_at, EXCLUDED.last_seen_at)
"""

SQL_DIM_SOURCE = """
INSERT INTO dwh.dim_source (source_id, source_type)
SELECT DISTINCT COALESCE(source_id, 'UNKNOWN'), '{stype}'
FROM public.{src}
WHERE id > %(from_id)s AND id <= %(max_id)s
ON CONFLICT (source_id) DO NOTHING
"""

SQL_DIM_REASON = """
INSERT INTO dwh.dim_rejection_reason (reason_code, category)
SELECT DISTINCT reason,
       CASE
         WHEN reason IN ('malformed_json', 'missing_event_id', 'missing_patient_or_session',
                         'unsupported_schema', 'unknown_event_type') THEN 'Structure'
         WHEN reason IN ('unknown_patient', 'unknown_session')        THEN 'Identity'
         WHEN reason IN ('bad_timestamp', 'bad_lab_timestamp')        THEN 'Timestamp'
         WHEN reason IN ('invalid_temperature', 'invalid_heart_rate', 'invalid_oxygen',
                         'invalid_blood_pressure')                    THEN 'Vital signs'
         WHEN reason IN ('invalid_pain', 'invalid_nausea')            THEN 'Nursing'
         WHEN reason IN ('unknown_lab_metric', 'invalid_unit', 'invalid_lab_value') THEN 'Laboratory'
         ELSE 'Other'
       END
FROM public.rejected_events
WHERE id > %(from_id)s AND id <= %(max_id)s
ON CONFLICT (reason_code) DO NOTHING
"""

# ---------------------------------------------------------------------------
# Fact loaders
# ---------------------------------------------------------------------------
SQL_FACT_VITALS = f"""
INSERT INTO dwh.fact_vitals (
    src_row_id, event_id, date_key, time_key, patient_key, source_key, risk_key,
    reading_time, published_at, stored_at,
    temperature, heart_rate, systolic_bp, diastolic_bp, oxygen_level, pulse_pressure,
    is_alert, is_high_temp, is_high_hr, is_low_oxygen, is_late,
    pipeline_latency_sec, event_delay_sec)
SELECT s.id, s.event_id,
       to_char(s.reading_time AT TIME ZONE 'UTC', 'YYYYMMDD')::int,
       (EXTRACT(hour   FROM s.reading_time AT TIME ZONE 'UTC') * 100
      + EXTRACT(minute FROM s.reading_time AT TIME ZONE 'UTC'))::int,
       p.patient_key, src.source_key, r.risk_key,
       s.reading_time, s.published_at, s.stored_at,
       s.temperature, s.heart_rate, s.systolic_bp, s.diastolic_bp, s.oxygen_level,
       s.systolic_bp - s.diastolic_bp,
       COALESCE(s.alert_status, FALSE),
       s.temperature >= 37.8,
       s.heart_rate  >= 100,
       s.oxygen_level <= 95,
       COALESCE(EXTRACT(EPOCH FROM (s.published_at - s.reading_time)), 0) > {LATE_THRESHOLD_SEC},
       ROUND(EXTRACT(EPOCH FROM (s.stored_at - s.published_at))::numeric, 2),
       ROUND(EXTRACT(EPOCH FROM (s.published_at - s.reading_time))::numeric, 2)
FROM public.patient_readings s
JOIN dwh.dim_patient    p   ON p.patient_id = s.patient_id AND p.session_id = s.session_id
JOIN dwh.dim_source     src ON src.source_id = COALESCE(s.source_id, 'UNKNOWN')
JOIN dwh.dim_risk_level r   ON r.risk_level = s.risk_level
WHERE s.id > %(from_id)s AND s.id <= %(max_id)s
ON CONFLICT DO NOTHING
"""

SQL_FACT_NURSING = f"""
INSERT INTO dwh.fact_nursing (
    src_row_id, event_id, date_key, time_key, patient_key, source_key, risk_key,
    recorded_at, published_at, stored_at,
    pain_level, nausea_level, max_symptom_score, is_late,
    pipeline_latency_sec, event_delay_sec)
SELECT s.id, s.event_id,
       to_char(s.recorded_at AT TIME ZONE 'UTC', 'YYYYMMDD')::int,
       (EXTRACT(hour   FROM s.recorded_at AT TIME ZONE 'UTC') * 100
      + EXTRACT(minute FROM s.recorded_at AT TIME ZONE 'UTC'))::int,
       p.patient_key, src.source_key, r.risk_key,
       s.recorded_at, s.published_at, s.stored_at,
       s.pain_level, s.nausea_level, GREATEST(s.pain_level, s.nausea_level),
       COALESCE(EXTRACT(EPOCH FROM (s.published_at - s.recorded_at)), 0) > {LATE_THRESHOLD_SEC},
       ROUND(EXTRACT(EPOCH FROM (s.stored_at - s.published_at))::numeric, 2),
       ROUND(EXTRACT(EPOCH FROM (s.published_at - s.recorded_at))::numeric, 2)
FROM public.nursing_reports s
JOIN dwh.dim_patient    p   ON p.patient_id = s.patient_id AND p.session_id = s.session_id
JOIN dwh.dim_source     src ON src.source_id = COALESCE(s.source_id, 'UNKNOWN')
JOIN dwh.dim_risk_level r   ON r.risk_level = CASE
         WHEN GREATEST(s.pain_level, s.nausea_level) >= 7 THEN 'Critical'
         WHEN GREATEST(s.pain_level, s.nausea_level) >= 4 THEN 'Warning'
         ELSE 'Normal' END
WHERE s.id > %(from_id)s AND s.id <= %(max_id)s
ON CONFLICT DO NOTHING
"""

SQL_FACT_LABS = """
INSERT INTO dwh.fact_labs (
    src_row_id, event_id, date_key, time_key, patient_key, source_key, test_key, risk_key,
    result_reported_at, published_at, stored_at, lab_value, is_abnormal, pipeline_latency_sec)
SELECT s.id, s.event_id,
       to_char(s.result_reported_at AT TIME ZONE 'UTC', 'YYYYMMDD')::int,
       (EXTRACT(hour   FROM s.result_reported_at AT TIME ZONE 'UTC') * 100
      + EXTRACT(minute FROM s.result_reported_at AT TIME ZONE 'UTC'))::int,
       p.patient_key, src.source_key, lt.test_key, r.risk_key,
       s.result_reported_at, s.published_at, s.stored_at,
       s.value,
       s.value < lt.warning_below,
       ROUND(EXTRACT(EPOCH FROM (s.stored_at - s.published_at))::numeric, 2)
FROM public.lab_results s
JOIN dwh.dim_patient    p   ON p.patient_id = s.patient_id AND p.session_id = s.session_id
JOIN dwh.dim_source     src ON src.source_id = COALESCE(s.source_id, 'UNKNOWN')
JOIN dwh.dim_lab_test   lt  ON lt.metric = s.metric
JOIN dwh.dim_risk_level r   ON r.risk_level = CASE
         WHEN s.value < lt.critical_below THEN 'Critical'
         WHEN s.value < lt.warning_below  THEN 'Warning'
         ELSE 'Normal' END
WHERE s.id > %(from_id)s AND s.id <= %(max_id)s
ON CONFLICT DO NOTHING
"""

SQL_FACT_REJECTED = """
INSERT INTO dwh.fact_rejected_events (src_row_id, date_key, time_key, reason_key, received_at, raw_message)
SELECT s.id,
       to_char(s.received_at AT TIME ZONE 'UTC', 'YYYYMMDD')::int,
       (EXTRACT(hour   FROM s.received_at AT TIME ZONE 'UTC') * 100
      + EXTRACT(minute FROM s.received_at AT TIME ZONE 'UTC'))::int,
       rr.reason_key, s.received_at, s.raw_message
FROM public.rejected_events s
JOIN dwh.dim_rejection_reason rr ON rr.reason_code = s.reason
WHERE s.id > %(from_id)s AND s.id <= %(max_id)s
ON CONFLICT DO NOTHING
"""

SOURCES = [
    dict(src="patient_readings", ts="reading_time", stype="Bedside device",
         dims=[SQL_DIM_PATIENT, SQL_DIM_SOURCE], fact=SQL_FACT_VITALS),
    dict(src="nursing_reports", ts="recorded_at", stype="Nurse station",
         dims=[SQL_DIM_PATIENT, SQL_DIM_SOURCE], fact=SQL_FACT_NURSING),
    dict(src="lab_results", ts="result_reported_at", stype="Laboratory",
         dims=[SQL_DIM_PATIENT, SQL_DIM_SOURCE], fact=SQL_FACT_LABS),
    dict(src="rejected_events", ts="received_at", stype="",
         dims=[SQL_DIM_REASON], fact=SQL_FACT_REJECTED),
]


# ---------------------------------------------------------------------------
def connect(retries=60, delay=3):
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(**DB)
            log.info("Connected to PostgreSQL at %s:%s/%s", DB["host"], DB["port"], DB["dbname"])
            return conn
        except psycopg2.OperationalError as exc:
            log.warning("Database not ready (%s/%s): %s", attempt, retries, str(exc).strip())
            time.sleep(delay)
    raise SystemExit("Could not connect to PostgreSQL")


def apply_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    conn.commit()
    log.info("Warehouse schema is up to date")


def rebuild(conn):
    with conn.cursor() as cur:
        cur.execute("""TRUNCATE dwh.fact_vitals, dwh.fact_nursing, dwh.fact_labs,
                       dwh.fact_rejected_events, dwh.fact_pipeline_throughput RESTART IDENTITY""")
        cur.execute("UPDATE dwh.etl_watermark SET last_id = 0, rows_loaded = 0")
    conn.commit()
    log.info("Fact tables emptied, watermarks reset -> full reload")


def load_source(cur, cfg):
    cur.execute(f"SELECT COALESCE(MAX(id), 0) FROM public.{cfg['src']}")
    max_id = cur.fetchone()[0]
    cur.execute("SELECT last_id FROM dwh.etl_watermark WHERE source_table = %s", (cfg["src"],))
    watermark = cur.fetchone()[0]
    params = {"from_id": max(watermark - OVERLAP, 0), "max_id": max_id}

    for dim_sql in cfg["dims"]:
        cur.execute(dim_sql.format(src=cfg["src"], ts=cfg["ts"], stype=cfg["stype"]), params)
    cur.execute(cfg["fact"], params)
    loaded = cur.rowcount

    cur.execute("""UPDATE dwh.etl_watermark
                   SET last_id = GREATEST(last_id, %s), rows_loaded = rows_loaded + %s,
                       last_run_at = now()
                   WHERE source_table = %s""", (max_id, loaded, cfg["src"]))
    return loaded


def snapshot_counters(cur):
    cur.execute("SELECT metric, value FROM public.pipeline_counters")
    c = {m: int(v) for m, v in cur.fetchall()}
    new = (c.get("received", 0), c.get("accepted", 0), c.get("rejected", 0), c.get("duplicate", 0))
    cur.execute("""SELECT received, accepted, rejected, duplicate_count
                   FROM dwh.fact_pipeline_throughput ORDER BY snapshot_key DESC LIMIT 1""")
    last = cur.fetchone()
    if last is None or tuple(int(x) for x in last) != new:
        cur.execute("""INSERT INTO dwh.fact_pipeline_throughput
                       (received, accepted, rejected, duplicate_count) VALUES (%s, %s, %s, %s)""", new)
        return 1
    return 0


def run_cycle(conn):
    stats = {}
    with conn.cursor() as cur:
        for cfg in SOURCES:
            stats[cfg["src"]] = load_source(cur, cfg)
        stats["throughput_snapshots"] = snapshot_counters(cur)
    conn.commit()
    return stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="run a single cycle and exit")
    parser.add_argument("--rebuild", action="store_true", help="truncate facts and reload everything")
    args = parser.parse_args()

    conn = connect()
    apply_schema(conn)
    if args.rebuild:
        rebuild(conn)

    while True:
        try:
            stats = run_cycle(conn)
            if any(stats.values()):
                log.info("Loaded: %s", ", ".join(f"{k}={v}" for k, v in stats.items() if v))
        except psycopg2.OperationalError as exc:
            log.error("Connection lost: %s", str(exc).strip())
            conn = connect()
        except psycopg2.Error as exc:
            conn.rollback()
            log.error("ETL cycle failed (will retry): %s", str(exc).strip())

        if args.once:
            break
        time.sleep(INTERVAL)
    conn.close()


if __name__ == "__main__":
    main()