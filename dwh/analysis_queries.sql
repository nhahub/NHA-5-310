-- =====================================================================
--  Example analytical queries on the star schema
--  Run with:  docker compose exec -T postgres psql -U monitor -d patients < dwh/analysis_queries.sql
--  or paste them into any SQL client (DBeaver, pgAdmin, Power BI, ...)
-- =====================================================================

-- 1) Which patients spend the most time in Critical state?
SELECT patient_id, readings, critical_readings, critical_pct
FROM dwh.vw_patient_risk_summary
ORDER BY critical_pct DESC;

-- 2) Risk distribution by period of the day
SELECT t.period_of_day, r.risk_level, count(*) AS readings
FROM dwh.fact_vitals f
JOIN dwh.dim_time t       ON t.time_key = f.time_key
JOIN dwh.dim_risk_level r ON r.risk_key = f.risk_key
GROUP BY t.period_of_day, r.risk_level, r.severity_rank
ORDER BY t.period_of_day, r.severity_rank;

-- 3) Daily trend: weekdays vs weekends
SELECT d.is_weekend, d.full_date, count(*) AS readings,
       round(100.0 * count(*) FILTER (WHERE f.is_alert) / count(*), 2) AS critical_pct
FROM dwh.fact_vitals f
JOIN dwh.dim_date d ON d.date_key = f.date_key
GROUP BY d.is_weekend, d.full_date
ORDER BY d.full_date;

-- 4) Patients with the highest average temperature over the last 24 hours
SELECT patient_id, round(avg(temperature), 2) AS avg_temp, max(temperature) AS max_temp
FROM dwh.vw_vitals_enriched
WHERE reading_time >= now() - interval '24 hours'
GROUP BY patient_id
ORDER BY avg_temp DESC;

-- 5) Alert bursts: patient-hours with 5 or more critical readings
SELECT patient_id, hour_start, readings, critical_readings
FROM dwh.vw_patient_hourly_vitals
WHERE critical_readings >= 5
ORDER BY critical_readings DESC;

-- 6) Laboratory: share of abnormal results per test
SELECT metric, test_name, count(*) AS results,
       round(100.0 * count(*) FILTER (WHERE is_abnormal) / count(*), 2) AS abnormal_pct
FROM dwh.vw_labs_enriched
GROUP BY metric, test_name
ORDER BY abnormal_pct DESC;

-- 7) Patients with a critical lab result AND a critical vital reading on the same day
SELECT DISTINCT l.patient_id, l.full_date
FROM dwh.vw_labs_enriched l
JOIN dwh.vw_vitals_enriched v
  ON v.patient_id = l.patient_id AND v.full_date = l.full_date
WHERE l.risk_level = 'Critical' AND v.risk_level = 'Critical'
ORDER BY l.full_date DESC, l.patient_id;

-- 8) Symptom burden: patients with the highest average pain
SELECT patient_id, round(avg(pain_level), 2) AS avg_pain, round(avg(nausea_level), 2) AS avg_nausea
FROM dwh.vw_nursing_enriched
GROUP BY patient_id
ORDER BY avg_pain DESC;

-- 9) Data quality: what is rejected most often?
SELECT * FROM dwh.vw_data_quality ORDER BY rejected_count DESC;

-- 10) Pipeline latency (P50 / P95 / max) and late-event rate
SELECT round(avg(pipeline_latency_sec), 2) AS avg_s,
       round((percentile_cont(0.50) WITHIN GROUP (ORDER BY pipeline_latency_sec))::numeric, 2) AS p50_s,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY pipeline_latency_sec))::numeric, 2) AS p95_s,
       max(pipeline_latency_sec) AS max_s,
       round(100.0 * count(*) FILTER (WHERE is_late) / count(*), 2) AS late_pct
FROM dwh.fact_vitals;

-- 11) Reconciliation: operational DB vs warehouse (differences should be 0)
SELECT 'vitals'  AS dataset, (SELECT count(*) FROM public.patient_readings) - (SELECT count(*) FROM dwh.fact_vitals)  AS diff
UNION ALL SELECT 'nursing', (SELECT count(*) FROM public.nursing_reports)  - (SELECT count(*) FROM dwh.fact_nursing)
UNION ALL SELECT 'labs',    (SELECT count(*) FROM public.lab_results)      - (SELECT count(*) FROM dwh.fact_labs)
UNION ALL SELECT 'rejected',(SELECT count(*) FROM public.rejected_events)  - (SELECT count(*) FROM dwh.fact_rejected_events);