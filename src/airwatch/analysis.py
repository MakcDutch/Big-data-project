"""BI layer and headline answers for the four project questions (Учасник 3).

The SQL views in ``sql/bi_views.sql`` are the single source of truth: the
dashboard, Genie and ``notebooks/07_analysis.py`` all read them. This module only
renders that file for a given ``catalog.schema`` and holds the headline queries,
so both can be tested locally with plain PySpark.
"""

from pathlib import Path
import re

_NAME = re.compile(r"[A-Za-z_][A-Za-z_0-9]*")


def qualified(catalog: str | None, schema: str) -> str:
    """Return ``catalog.schema`` (or just ``schema`` for local Spark)."""
    parts = [p for p in (catalog, schema) if p]
    if not parts or not all(_NAME.fullmatch(p) for p in parts):
        raise ValueError(f"Invalid catalog/schema: {catalog!r}.{schema!r}")
    return ".".join(parts)


def bi_statements(sql_text: str, db: str) -> list[str]:
    """Split the BI file on ``;;`` lines and substitute ``{db}``."""
    statements = []
    for chunk in re.split(r"(?m)^\s*;;\s*$", sql_text):
        body = "\n".join(line for line in chunk.splitlines() if not line.lstrip().startswith("--")).strip()
        body = body.rstrip(";").strip()
        if body:
            statements.append(body.replace("{db}", db))
    return statements


def create_bi_views(spark, repo: Path, db: str) -> list[str]:
    """Create or replace every ``bi_*`` view; returns the view names."""
    text = (Path(repo) / "sql/bi_views.sql").read_text(encoding="utf-8")
    created = []
    for statement in bi_statements(text, db):
        spark.sql(statement)
        match = re.search(r"VIEW\s+(\S+)", statement)
        if match:
            created.append(match.group(1))
    return created


def headline_queries(db: str) -> dict[str, str]:
    """One-row (or small) queries whose results go to slides and README."""
    return {
        # Q1: how often is the WHO daily guideline exceeded?
        "q1_overall": f"""
SELECT COUNT(DISTINCT location_id) AS stations,
       COUNT_IF(is_valid_day) AS valid_station_days,
       COUNT_IF(exceeds_who) AS who_exceed_days,
       ROUND(100 * COUNT_IF(exceeds_who) / COUNT_IF(is_valid_day), 1) AS who_exceed_pct,
       ROUND(AVG(CASE WHEN is_valid_day THEN pm25_mean END), 2) AS pm25_avg,
       MIN(date) AS first_date,
       MAX(date) AS last_date
FROM {db}.bi_daily_pm25""",
        "q1_by_station": f"""
SELECT station_name, city, provider_type, valid_days, who_exceed_days, who_exceed_pct,
       pm25_avg, times_who_annual_guideline
FROM {db}.bi_station_summary
ORDER BY who_exceed_pct DESC""",
        "q1_by_season": f"""
SELECT season,
       COUNT_IF(is_valid_day) AS valid_station_days,
       ROUND(100 * COUNT_IF(exceeds_who) / COUNT_IF(is_valid_day), 1) AS who_exceed_pct,
       ROUND(AVG(CASE WHEN is_valid_day THEN pm25_mean END), 2) AS pm25_avg
FROM {db}.bi_daily_pm25
GROUP BY season
ORDER BY CASE season WHEN 'winter' THEN 1 WHEN 'spring' THEN 2 WHEN 'summer' THEN 3 ELSE 4 END""",
        "q1_by_weekday": f"""
SELECT weekday_num, weekday_name,
       ROUND(AVG(CASE WHEN is_valid_day THEN pm25_mean END), 2) AS pm25_avg,
       ROUND(100 * COUNT_IF(exceeds_who) / COUNT_IF(is_valid_day), 1) AS who_exceed_pct
FROM {db}.bi_daily_pm25
GROUP BY weekday_num, weekday_name
ORDER BY weekday_num""",
        "q1_by_hour": f"""
SELECT hour_local,
       ROUND(AVG(pm25), 2) AS pm25_avg,
       ROUND(AVG(CASE WHEN heating_season THEN pm25 END), 2) AS pm25_avg_heating,
       ROUND(AVG(CASE WHEN NOT heating_season THEN pm25 END), 2) AS pm25_avg_non_heating
FROM {db}.bi_hourly_pm25
GROUP BY hour_local
ORDER BY hour_local""",
        # Q2: how much does the heating season raise PM2.5?
        "q2_heating": f"""
SELECT ROUND(AVG(CASE WHEN is_valid_day AND heating_season THEN pm25_mean END), 2) AS pm25_avg_heating,
       ROUND(AVG(CASE WHEN is_valid_day AND NOT heating_season THEN pm25_mean END), 2) AS pm25_avg_non_heating,
       ROUND(AVG(CASE WHEN is_valid_day AND heating_season THEN pm25_mean END)
             / AVG(CASE WHEN is_valid_day AND NOT heating_season THEN pm25_mean END), 2) AS heating_ratio,
       ROUND(100 * COUNT_IF(exceeds_who AND heating_season)
             / NULLIF(COUNT_IF(exceeds_who), 0), 1) AS share_of_exceed_days_in_heating_pct
FROM {db}.bi_daily_pm25""",
        "q2_by_station": f"""
SELECT station_name, city, pm25_avg_heating, pm25_avg_non_heating, heating_ratio,
       who_exceed_pct_heating, who_exceed_pct_non_heating
FROM {db}.bi_station_summary
ORDER BY heating_ratio DESC""",
        # Q3: does the model beat "tomorrow = today"?
        "q3_overall": f"""
SELECT split, model_version, model_mae, baseline_mae, improvement_pct, model_rmse, baseline_rmse
FROM {db}.bi_model_scorecard
WHERE is_overall
ORDER BY CASE split WHEN 'valid' THEN 1 ELSE 2 END""",
        "q3_test_detail": f"""
SELECT COUNT(*) AS test_forecasts,
       COUNT(DISTINCT location_id) AS stations,
       MIN(target_date) AS first_target_date,
       MAX(target_date) AS last_target_date,
       ROUND(100 * AVG(CAST(model_closer AS INT)), 1) AS model_closer_pct,
       (SELECT COUNT(*) FROM {db}.bi_model_scorecard
         WHERE split = 'test' AND NOT is_overall AND improvement_pct > 0) AS stations_model_better
FROM {db}.bi_forecast""",
        "q3_by_station": f"""
SELECT scope AS station_name, city, model_mae, baseline_mae, improvement_pct
FROM {db}.bi_model_scorecard
WHERE split = 'test' AND NOT is_overall
ORDER BY improvement_pct DESC""",
        # Q4: how reliable are the sensors?
        "q4_overall": f"""
SELECT SUM(n_readings) AS readings,
       SUM(n_flagged) AS flagged_readings,
       ROUND(100 * SUM(n_flagged) / SUM(n_readings), 2) AS flagged_pct,
       ROUND(100 * SUM(CASE WHEN parameter = 'pm25' THEN n_flagged END)
             / SUM(CASE WHEN parameter = 'pm25' THEN n_readings END), 2) AS pm25_flagged_pct,
       (SELECT SUM(n_rows) FROM {db}.bi_quarantine_summary) AS quarantined_rows
FROM {db}.bi_anomaly_rates""",
        "q4_by_provider": f"""
SELECT provider_type,
       SUM(n_readings) AS readings,
       ROUND(100 * SUM(n_flagged) / SUM(n_readings), 2) AS flagged_pct,
       ROUND(100 * SUM(CASE WHEN parameter = 'pm25' THEN n_flagged END)
             / SUM(CASE WHEN parameter = 'pm25' THEN n_readings END), 2) AS pm25_flagged_pct
FROM {db}.bi_anomaly_rates
GROUP BY provider_type
ORDER BY provider_type""",
        "q4_by_rule": f"""
SELECT rule, COUNT(*) AS flags, COUNT(DISTINCT location_id) AS stations
FROM {db}.bi_anomalies
GROUP BY rule
ORDER BY flags DESC""",
        "q4_quarantine": f"""
SELECT dq_rule, dq_reason, SUM(n_rows) AS n_rows
FROM {db}.bi_quarantine_summary
GROUP BY dq_rule, dq_reason
ORDER BY n_rows DESC""",
    }


def rows_to_json(rows) -> list[dict]:
    """Spark Rows to JSON-safe dicts (dates and decimals as strings/floats)."""
    out = []
    for row in rows:
        item = {}
        for key, value in row.asDict().items():
            if value is None or isinstance(value, (bool, int, float, str)):
                item[key] = value
            elif hasattr(value, "is_finite"):  # Decimal
                item[key] = float(value)
            else:
                item[key] = str(value)
        out.append(item)
    return out
