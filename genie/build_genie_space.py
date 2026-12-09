"""Build the AirWatch Genie space definition from code.

Usage:  python genie/build_genie_space.py [catalog.schema] [output.json]
Writes  genie/genie_space.json  (the `serialized_space` payload of the Genie API)

Deploy (new space):
  databricks genie create-space <warehouse_id> "$(cat genie/genie_space.json)" \
      --title "AirWatch - air quality analyst" --parent-path /Users/<me>/airwatch
Or in the UI: Genie -> New, add the bi_* views listed below and paste the
instructions and example SQL from the JSON.

Every table is a read-only `bi_*` view (sql/bi_views.sql). The example SQL
queries are the same headline queries that notebooks/07_analysis.py runs, so
Genie and the notebook give the same numbers. Owner: Учасник 3 (Максим).
"""
import json
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.airwatch.analysis import headline_queries  # noqa: E402

DB = sys.argv[1] if len(sys.argv) > 1 else "workspace.airwatch"
NS = uuid.UUID("3a7d0c1e-9f64-4c2b-8e15-5b0f2d6a7c41")


def gid(text):
    """Deterministic 32-hex id so regenerating the file gives a stable diff."""
    return uuid.uuid5(NS, text).hex


def lines(text):
    out = text.strip("\n").split("\n")
    return [line + "\n" for line in out[:-1]] + [out[-1]]


# view -> columns with entity matching (values people type in questions)
TABLES = {
    "bi_station": ["station_name", "city", "country", "provider_type"],
    "bi_daily_pm25": ["station_name", "city", "country", "provider_type", "season", "weekday_name"],
    "bi_hourly_pm25": ["station_name", "city", "country", "provider_type"],
    "bi_monthly_pm25": ["station_name", "city", "country", "provider_type"],
    "bi_station_summary": ["station_name", "city", "country", "provider_type"],
    "bi_forecast": ["station_name", "city", "country", "provider_type"],
    "bi_model_scorecard": ["scope", "city", "split", "provider_type"],
    "bi_anomalies": ["station_name", "city", "parameter", "rule", "provider_type"],
    "bi_anomaly_rates": ["station_name", "city", "parameter", "provider_type"],
    "bi_quarantine_summary": ["dq_rule", "station_name", "city", "parameter"],
}

INSTRUCTIONS = """
You are an air-quality analyst for the AirWatch project (UCU Big Data course). Answer in the language of the question (usually Ukrainian).

DATA
- Hourly measurements from the OpenAQ archive for selected monitoring stations in Poland (PL) and Czechia (CZ), January 2025 to October 2026.
- bi_station lists the stations. provider_type 'government' = official reference station, 'low_cost' = low-cost sensor. Never invent stations or cities that are not in bi_station; if asked about another city or country (for example Ukraine), say it is not in the data.
- PM2.5 values are µg/m³. Dates in the daily tables are UTC dates; hour_local in bi_hourly_pm25 is local time (CET/CEST).

WHO GUIDELINE AND VALID DAYS
- The WHO 2021 daily guideline for PM2.5 is 15 µg/m³; the long-term (annual) guideline is 5 µg/m³.
- A station-day is valid only when is_valid_day = true (at least 18 hourly values). exceeds_who is already false for invalid days.
- Share of days above the guideline = COUNT_IF(exceeds_who) / COUNT_IF(is_valid_day). Average PM2.5 = AVG(pm25_mean) over valid days only.
- For per-station totals prefer bi_station_summary; for monthly trends bi_monthly_pm25; for hour-of-day profiles bi_hourly_pm25.
- Never average station-level percentages to get an overall percentage; recompute from bi_daily_pm25.

HEATING SEASON
- heating_season = October to April. heating_ratio in bi_station_summary = average PM2.5 in heating season / outside it.

FORECAST MODEL
- The model (Spark ML GBTRegressor, registered as pm25_forecaster) predicts the next day's mean PM2.5 for a station. The baseline is "tomorrow = today" (persistence).
- Report quality with bi_model_scorecard: use split = 'test' unless the user asks for validation. is_overall = true is the overall row; other rows are per station (scope = station name).
- improvement_pct > 0 means the model has lower MAE than the baseline. Errors are in µg/m³.
- bi_forecast has one row per test forecast: feature_date is the last observed day, target_date the forecast day; model_error = forecast - actual (negative = under-forecast).

ANOMALIES AND DATA QUALITY
- bi_anomalies holds flagged readings. rule = 'frozen_value' (the same value for 6+ hours in a row, score = run length), 'sudden_jump' (hour-to-hour change >= 25, score = signed change), 'robust_z_score' (score = robust z, flagged when |z| >= 3.5). One reading can be flagged by several rules.
- For "what share of readings is anomalous" use bi_anomaly_rates: SUM(n_flagged) / SUM(n_readings); it counts each reading once.
- A flag means "suspicious", not "proven wrong". Impossible values never reach Silver: they are in bi_quarantine_summary (for example negative concentrations).
"""

QUESTIONS = {
    "q1_overall": "Який відсоток днів перевищує денну норму ВООЗ для PM2.5?",
    "q1_by_station": "На яких станціях найчастіше перевищується норма ВООЗ?",
    "q1_by_season": "Як змінюється забруднення PM2.5 по сезонах?",
    "q1_by_hour": "О котрій годині доби повітря найбрудніше?",
    "q2_heating": "Наскільки опалювальний сезон погіршує PM2.5?",
    "q3_overall": "Наскільки модель краща за прогноз «завтра = сьогодні»?",
    "q3_by_station": "На яких станціях модель прогнозує найкраще?",
    "q4_by_provider": "Чи частіше дешеві сенсори дають аномалії, ніж державні станції?",
    "q4_quarantine": "Скільки рядків потрапило в карантин і з яких причин?",
}

SAMPLE_QUESTIONS = [
    "Яке місто має найбрудніше повітря?",
    "Скільки днів у Кракові PM2.5 був вище норми ВООЗ?",
    "Порівняй PM2.5 взимку і влітку по містах",
    "Наскільки модель краща за базовий прогноз?",
    "Які станції мають найбільше завислих значень?",
    "Який найгірший день за PM2.5 і на якій станції?",
]

queries = headline_queries(DB)
space = {
    "version": 2,
    "config": {"sample_questions": [{"id": gid("sq:" + q), "question": [q]} for q in SAMPLE_QUESTIONS]},
    "data_sources": {
        "tables": [
            {
                "identifier": f"{DB}.{t}",
                "column_configs": [
                    {"column_name": c, "enable_format_assistance": True, "enable_entity_matching": True}
                    for c in sorted(cols)
                ],
            }
            for t, cols in sorted(TABLES.items())
        ]
    },
    "instructions": {
        "text_instructions": [{"id": gid("instructions"), "content": lines(INSTRUCTIONS)}],
        "example_question_sqls": [
            {"id": gid("ex:" + key), "question": [question], "sql": lines(queries[key].strip())}
            for key, question in QUESTIONS.items()
        ],
    },
}

# The Genie API requires every id-bearing list to be sorted by id.
space["config"]["sample_questions"].sort(key=lambda x: x["id"])
space["instructions"]["example_question_sqls"].sort(key=lambda x: x["id"])

out = Path(sys.argv[2]) if len(sys.argv) > 2 else Path(__file__).with_name("genie_space.json")
out.write_text(json.dumps(space, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"wrote {out} ({len(TABLES)} tables, {len(QUESTIONS)} example queries)")
