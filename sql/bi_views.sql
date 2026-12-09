-- AirWatch BI semantic layer (Учасник 3: Максим).
--
-- Read-only views `bi_*` over the Silver and Gold contract tables. Nothing is
-- materialised and no upstream table is changed. `{db}` is replaced with
-- `<catalog>.<schema>` by notebooks/06_bi_refresh.py (default workspace.airwatch).
-- Statements are separated by lines that contain only ';;'.
--
-- Conventions used by the dashboard and Genie:
-- * PM2.5 in µg/m³. A station-day counts only if it has >= 18 hourly values
--   (75 %), the usual completeness rule for a daily mean.
-- * WHO 2021 guideline: daily PM2.5 mean above 15 µg/m³ is an exceedance;
--   the long-term (annual) guideline is 5 µg/m³.
-- * Heating season = October to April, the same definition as gold_features.
-- * Dates in Gold are UTC dates. Hour-of-day uses local time Europe/Warsaw
--   (Poland and Czechia share the CET/CEST zone).

CREATE OR REPLACE VIEW {db}.bi_station
COMMENT 'Selected monitoring stations (one row per station). provider_type: government = official reference station, low_cost = low-cost sensor.'
AS
SELECT location_id,
       name AS station_name,
       city,
       country,
       provider_type,
       lat,
       lon,
       ROUND(coverage_pct, 2) AS pm25_coverage_pct
FROM {db}.dim_station
WHERE is_selected;
;;

CREATE OR REPLACE VIEW {db}.bi_daily_pm25
COMMENT 'Daily PM2.5 per station (UTC date). exceeds_who is true only for valid days (>= 18 hours) with mean above 15 µg/m³.'
AS
SELECT s.location_id,
       s.station_name,
       s.city,
       s.country,
       s.provider_type,
       d.date,
       YEAR(d.date) AS year,
       MONTH(d.date) AS month,
       TRUNC(d.date, 'MM') AS month_start,
       (DAYOFWEEK(d.date) + 5) % 7 + 1 AS weekday_num,
       DATE_FORMAT(d.date, 'EEE') AS weekday_name,
       DAYOFWEEK(d.date) IN (1, 7) AS is_weekend,
       CASE WHEN MONTH(d.date) IN (12, 1, 2) THEN 'winter'
            WHEN MONTH(d.date) IN (3, 4, 5) THEN 'spring'
            WHEN MONTH(d.date) IN (6, 7, 8) THEN 'summer'
            ELSE 'autumn' END AS season,
       MONTH(d.date) IN (10, 11, 12, 1, 2, 3, 4) AS heating_season,
       d.mean_value AS pm25_mean,
       d.max_value AS pm25_max,
       d.n_hours,
       d.n_hours >= 18 AS is_valid_day,
       d.n_hours >= 18 AND d.mean_value > 15 AS exceeds_who
FROM {db}.gold_daily_station d
JOIN {db}.bi_station s ON s.location_id = d.location_id
WHERE d.parameter = 'pm25';
;;

CREATE OR REPLACE VIEW {db}.bi_hourly_pm25
COMMENT 'Hourly PM2.5 readings from Silver with local time (Europe/Warsaw). Average per hour when a station has several PM2.5 sensors.'
AS
SELECT s.location_id,
       s.station_name,
       s.city,
       s.country,
       s.provider_type,
       m.sensor_id,
       m.ts_utc,
       FROM_UTC_TIMESTAMP(m.ts_utc, 'Europe/Warsaw') AS ts_local,
       TO_DATE(FROM_UTC_TIMESTAMP(m.ts_utc, 'Europe/Warsaw')) AS date_local,
       HOUR(FROM_UTC_TIMESTAMP(m.ts_utc, 'Europe/Warsaw')) AS hour_local,
       MONTH(FROM_UTC_TIMESTAMP(m.ts_utc, 'Europe/Warsaw')) IN (10, 11, 12, 1, 2, 3, 4) AS heating_season,
       m.value AS pm25
FROM {db}.silver_measurements m
JOIN {db}.bi_station s ON s.location_id = m.location_id
WHERE m.parameter = 'pm25';
;;

CREATE OR REPLACE VIEW {db}.bi_station_summary
COMMENT 'One row per station: WHO exceedance days and heating-season effect, computed on valid days only. heating_ratio = mean in heating season / mean outside it.'
AS
WITH agg AS (
  SELECT location_id, station_name, city, country, provider_type,
         COUNT_IF(is_valid_day) AS valid_days,
         COUNT_IF(exceeds_who) AS who_exceed_days,
         COUNT_IF(is_valid_day AND heating_season) AS valid_days_heating,
         COUNT_IF(exceeds_who AND heating_season) AS who_exceed_days_heating,
         COUNT_IF(is_valid_day AND NOT heating_season) AS valid_days_non_heating,
         COUNT_IF(exceeds_who AND NOT heating_season) AS who_exceed_days_non_heating,
         AVG(CASE WHEN is_valid_day THEN pm25_mean END) AS pm25_avg,
         AVG(CASE WHEN is_valid_day AND heating_season THEN pm25_mean END) AS pm25_avg_heating,
         AVG(CASE WHEN is_valid_day AND NOT heating_season THEN pm25_mean END) AS pm25_avg_non_heating,
         MAX(CASE WHEN is_valid_day THEN pm25_mean END) AS pm25_worst_day
  FROM {db}.bi_daily_pm25
  GROUP BY location_id, station_name, city, country, provider_type
)
SELECT location_id, station_name, city, country, provider_type,
       valid_days,
       who_exceed_days,
       ROUND(100 * who_exceed_days / NULLIF(valid_days, 0), 1) AS who_exceed_pct,
       ROUND(100 * who_exceed_days_heating / NULLIF(valid_days_heating, 0), 1) AS who_exceed_pct_heating,
       ROUND(100 * who_exceed_days_non_heating / NULLIF(valid_days_non_heating, 0), 1) AS who_exceed_pct_non_heating,
       ROUND(pm25_avg, 2) AS pm25_avg,
       ROUND(pm25_avg / 5, 1) AS times_who_annual_guideline,
       ROUND(pm25_avg_heating, 2) AS pm25_avg_heating,
       ROUND(pm25_avg_non_heating, 2) AS pm25_avg_non_heating,
       ROUND(pm25_avg_heating / NULLIF(pm25_avg_non_heating, 0), 2) AS heating_ratio,
       ROUND(pm25_worst_day, 1) AS pm25_worst_day
FROM agg;
;;

CREATE OR REPLACE VIEW {db}.bi_monthly_pm25
COMMENT 'Monthly PM2.5 per station on valid days: mean and number of WHO exceedance days.'
AS
SELECT location_id, station_name, city, country, provider_type,
       month_start,
       BOOL_OR(heating_season) AS heating_season,
       COUNT_IF(is_valid_day) AS valid_days,
       COUNT_IF(exceeds_who) AS who_exceed_days,
       ROUND(100 * COUNT_IF(exceeds_who) / NULLIF(COUNT_IF(is_valid_day), 0), 1) AS who_exceed_pct,
       ROUND(AVG(CASE WHEN is_valid_day THEN pm25_mean END), 2) AS pm25_avg
FROM {db}.bi_daily_pm25
GROUP BY location_id, station_name, city, country, provider_type, month_start;
;;

CREATE OR REPLACE VIEW {db}.bi_forecast
COMMENT 'Test-period next-day PM2.5 forecasts. feature_date is the last observed day, target_date = feature_date + 1. error = forecast - actual (negative = under-forecast).'
AS
SELECT p.location_id,
       s.station_name,
       s.city,
       s.country,
       s.provider_type,
       p.date AS feature_date,
       DATE_ADD(p.date, 1) AS target_date,
       p.y_true AS pm25_actual,
       p.y_pred AS pm25_model,
       p.y_pred_baseline AS pm25_baseline,
       p.y_pred - p.y_true AS model_error,
       ABS(p.y_pred - p.y_true) AS model_abs_error,
       ABS(p.y_pred_baseline - p.y_true) AS baseline_abs_error,
       ABS(p.y_pred - p.y_true) < ABS(p.y_pred_baseline - p.y_true) AS model_closer,
       p.model_version
FROM {db}.gold_predictions p
JOIN {db}.bi_station s ON s.location_id = p.location_id;
;;

CREATE OR REPLACE VIEW {db}.bi_model_scorecard
COMMENT 'Model vs baseline (tomorrow = today) per split, overall and per station. improvement_pct > 0 means the model is better on MAE.'
AS
WITH m AS (
  SELECT model_version, split,
         CASE WHEN metric LIKE 'station:%' THEN CAST(SPLIT_PART(metric, ':', 2) AS BIGINT) END AS location_id,
         CASE WHEN metric LIKE 'station:%' THEN SPLIT_PART(metric, ':', 3) ELSE metric END AS metric_name,
         value
  FROM {db}.gold_model_metrics
),
w AS (
  SELECT model_version, split, location_id,
         MAX(CASE WHEN metric_name = 'model_mae' THEN value END) AS model_mae,
         MAX(CASE WHEN metric_name = 'baseline_mae' THEN value END) AS baseline_mae,
         MAX(CASE WHEN metric_name = 'model_rmse' THEN value END) AS model_rmse,
         MAX(CASE WHEN metric_name = 'baseline_rmse' THEN value END) AS baseline_rmse
  FROM m
  GROUP BY model_version, split, location_id
)
SELECT w.model_version,
       w.split,
       w.location_id IS NULL AS is_overall,
       w.location_id,
       COALESCE(s.station_name, 'All stations') AS scope,
       s.city,
       s.provider_type,
       ROUND(w.model_mae, 3) AS model_mae,
       ROUND(w.baseline_mae, 3) AS baseline_mae,
       ROUND(w.model_rmse, 3) AS model_rmse,
       ROUND(w.baseline_rmse, 3) AS baseline_rmse,
       ROUND(100 * (w.baseline_mae - w.model_mae) / NULLIF(w.baseline_mae, 0), 1) AS improvement_pct
FROM w
LEFT JOIN {db}.bi_station s ON s.location_id = w.location_id;
;;

CREATE OR REPLACE VIEW {db}.bi_anomalies
COMMENT 'Flagged sensor readings. rule: frozen_value (score = run length in hours), sudden_jump (score = signed hour-to-hour change), robust_z_score (score = robust z). One reading can be flagged by several rules.'
AS
SELECT a.location_id,
       s.station_name,
       s.city,
       s.country,
       s.provider_type,
       a.sensor_id,
       a.parameter,
       a.ts_utc,
       TO_DATE(a.ts_utc) AS date,
       a.rule,
       a.score
FROM {db}.gold_anomalies a
JOIN {db}.bi_station s ON s.location_id = a.location_id;
;;

CREATE OR REPLACE VIEW {db}.bi_anomaly_rates
COMMENT 'Share of Silver readings flagged as anomalous per station and parameter. flagged_pct counts each reading once even if several rules flag it.'
AS
WITH readings AS (
  SELECT location_id, parameter, COUNT(*) AS n_readings
  FROM {db}.silver_measurements
  GROUP BY location_id, parameter
),
flags AS (
  SELECT location_id, parameter,
         COUNT(DISTINCT sensor_id, ts_utc) AS n_flagged,
         COUNT_IF(rule = 'frozen_value') AS n_frozen_value,
         COUNT_IF(rule = 'sudden_jump') AS n_sudden_jump,
         COUNT_IF(rule = 'robust_z_score') AS n_robust_z_score
  FROM {db}.gold_anomalies
  GROUP BY location_id, parameter
)
SELECT s.location_id, s.station_name, s.city, s.country, s.provider_type,
       r.parameter,
       r.n_readings,
       COALESCE(f.n_flagged, 0) AS n_flagged,
       ROUND(100 * COALESCE(f.n_flagged, 0) / r.n_readings, 2) AS flagged_pct,
       COALESCE(f.n_frozen_value, 0) AS n_frozen_value,
       COALESCE(f.n_sudden_jump, 0) AS n_sudden_jump,
       COALESCE(f.n_robust_z_score, 0) AS n_robust_z_score
FROM readings r
JOIN {db}.bi_station s ON s.location_id = r.location_id
LEFT JOIN flags f ON f.location_id = r.location_id AND f.parameter = r.parameter;
;;

CREATE OR REPLACE VIEW {db}.bi_quarantine_summary
COMMENT 'Rows rejected by Silver quality rules, per rule, station and parameter. station_name is NULL when the row had no valid station key.'
AS
SELECT q.dq_rule,
       q.dq_reason,
       q.location_id,
       s.station_name,
       s.city,
       s.provider_type,
       q.parameter,
       COUNT(*) AS n_rows
FROM {db}.silver_quarantine q
LEFT JOIN {db}.bi_station s ON s.location_id = q.location_id
GROUP BY q.dq_rule, q.dq_reason, q.location_id, s.station_name, s.city, s.provider_type, q.parameter;
;;

CREATE OR REPLACE VIEW {db}.bi_dq_checks
COMMENT 'Latest result of every Silver data-quality check (from dq_audit). status: PASS, WARN (non-blocking) or FAIL (blocking).'
AS
SELECT run_id, `table` AS checked_table, rule, n_checked, n_failed, status, checked_at
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY `table`, rule ORDER BY checked_at DESC) AS rn
  FROM {db}.dq_audit
) latest
WHERE rn = 1;
