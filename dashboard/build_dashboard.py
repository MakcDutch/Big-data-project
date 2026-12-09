"""Build the AirWatch AI/BI (Lakeview) dashboard definition from code.

Usage:  python dashboard/build_dashboard.py [catalog.schema] [output.json]
Writes  dashboard/airwatch.lvdash.json

Import in Databricks: Dashboards -> Create -> Import dashboard from file, pick a
SQL warehouse, then Publish. Every dataset reads the read-only `bi_*` views
(sql/bi_views.sql), so a rerun of the pipeline refreshes the dashboard without
editing this file. Owner: Учасник 3 (Максим).
"""
import json
import sys
from pathlib import Path

DB = sys.argv[1] if len(sys.argv) > 1 else "workspace.airwatch"

datasets = []
pages = []


def dataset(name, display, sql):
    datasets.append({"name": name, "displayName": display, "queryLines": [sql.strip()]})
    return name


def categorical(field, label):
    return {"fieldName": field, "scale": {"type": "categorical"}, "displayName": label}


class Page:
    def __init__(self, name, title):
        self.page = {"name": name, "displayName": title, "pageType": "PAGE_TYPE_CANVAS", "layout": []}
        pages.append(self.page)
        self.n = 0

    def _add(self, widget, x, y, w, h):
        self.page["layout"].append({"widget": widget, "position": {"x": x, "y": y, "width": w, "height": h}})

    def _name(self):
        self.n += 1
        return f"{self.page['name']}_w{self.n}"

    def text(self, lines, x, y, w, h):
        md = [line + "\n\n" for line in lines[:-1]] + lines[-1:]
        self._add({"name": self._name(), "multilineTextboxSpec": {"lines": md}}, x, y, w, h)

    def chart(self, ds, fields, spec, x, y, w, h):
        self._add({
            "name": self._name(),
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": ds,
                    "fields": [{"name": f, "expression": f"`{f}`"} for f in fields],
                    "disaggregated": True,
                },
            }],
            "spec": spec,
        }, x, y, w, h)


def frame(title, description=None):
    out = {"showTitle": True, "title": title}
    if description:
        out["showDescription"] = True
        out["description"] = description
    return out


def xy(widget_type, x, y, title, desc=None, color=None, x_type="categorical", stack=None, horizontal=False):
    enc = {
        "x": {"fieldName": x[0], "scale": {"type": x_type}, "displayName": x[1]},
        "y": {"fieldName": y[0], "scale": {"type": "quantitative"}, "displayName": y[1]},
    }
    if horizontal:
        enc["x"], enc["y"] = (
            {"fieldName": y[0], "scale": {"type": "quantitative"}, "displayName": y[1]},
            {"fieldName": x[0], "scale": {"type": x_type, "sort": {"by": "x-reversed"}}, "displayName": x[1]},
        )
    if color:
        enc["color"] = color
    spec = {"version": 3, "widgetType": widget_type, "encodings": enc, "frame": frame(title, desc)}
    if stack:
        spec["mark"] = {"layout": stack}
    return spec


def bar(*args, **kwargs):
    return xy("bar", *args, **kwargs)


def line(*args, **kwargs):
    return xy("line", *args, **kwargs)


def table(columns, title, desc=None):
    return {
        "version": 2,
        "widgetType": "table",
        "encodings": {"columns": [{"fieldName": c, "displayName": d} for c, d in columns]},
        "frame": frame(title, desc),
    }


def counter(field, label, title, desc=None):
    return {
        "version": 2,
        "widgetType": "counter",
        "encodings": {"value": {"fieldName": field, "displayName": label}},
        "frame": frame(title, desc),
    }


# --------------------------------------------------------------------------
# Datasets (all over the bi_* views)
# --------------------------------------------------------------------------
ds_kpi = dataset("kpi", "Headline numbers", f"""
SELECT d.stations, d.valid_station_days, d.who_exceed_pct, d.pm25_avg,
       m.model_mae, m.baseline_mae, m.improvement_pct,
       a.pm25_flagged_pct
FROM (SELECT COUNT(DISTINCT location_id) AS stations,
             COUNT_IF(is_valid_day) AS valid_station_days,
             ROUND(100 * COUNT_IF(exceeds_who) / COUNT_IF(is_valid_day), 1) AS who_exceed_pct,
             ROUND(AVG(CASE WHEN is_valid_day THEN pm25_mean END), 1) AS pm25_avg
      FROM {DB}.bi_daily_pm25) d
CROSS JOIN (SELECT ROUND(model_mae, 2) AS model_mae, ROUND(baseline_mae, 2) AS baseline_mae, improvement_pct
            FROM {DB}.bi_model_scorecard WHERE is_overall AND split = 'test') m
CROSS JOIN (SELECT ROUND(100 * SUM(n_flagged) / SUM(n_readings), 2) AS pm25_flagged_pct
            FROM {DB}.bi_anomaly_rates WHERE parameter = 'pm25') a""")

ds_station = dataset("station_summary", "Station summary", f"""
SELECT station_name, city, country,
       CASE provider_type WHEN 'government' THEN 'державна' ELSE 'дешевий сенсор' END AS provider,
       valid_days, who_exceed_days, who_exceed_pct, pm25_avg, times_who_annual_guideline,
       pm25_avg_heating, pm25_avg_non_heating, heating_ratio, pm25_worst_day
FROM {DB}.bi_station_summary
ORDER BY who_exceed_pct DESC""")

ds_monthly = dataset("monthly_city", "Monthly PM2.5 by city", f"""
SELECT city, month_start,
       ROUND(AVG(CASE WHEN is_valid_day THEN pm25_mean END), 1) AS pm25_avg
FROM {DB}.bi_daily_pm25
GROUP BY city, month_start
ORDER BY month_start""")

ds_season = dataset("season", "WHO exceedance by season", f"""
SELECT CASE season WHEN 'winter' THEN '1 зима' WHEN 'spring' THEN '2 весна'
                   WHEN 'summer' THEN '3 літо' ELSE '4 осінь' END AS season_label,
       ROUND(100 * COUNT_IF(exceeds_who) / COUNT_IF(is_valid_day), 1) AS who_exceed_pct
FROM {DB}.bi_daily_pm25
GROUP BY season""")

ds_weekday = dataset("weekday", "PM2.5 by weekday", f"""
SELECT CONCAT(weekday_num, ' ', weekday_name) AS weekday_label,
       ROUND(AVG(CASE WHEN is_valid_day THEN pm25_mean END), 2) AS pm25_avg
FROM {DB}.bi_daily_pm25
GROUP BY weekday_num, weekday_name""")

ds_hour = dataset("hour_profile", "PM2.5 by local hour", f"""
SELECT hour_local,
       CASE WHEN heating_season THEN 'опалювальний сезон' ELSE 'поза сезоном' END AS period,
       ROUND(AVG(pm25), 2) AS pm25_avg
FROM {DB}.bi_hourly_pm25
GROUP BY hour_local, heating_season
ORDER BY hour_local""")

ds_heating = dataset("heating_by_station", "Heating vs non-heating by station", f"""
SELECT station_name, 'опалювальний (жовт.–квіт.)' AS period, pm25_avg_heating AS pm25_avg FROM {DB}.bi_station_summary
UNION ALL
SELECT station_name, 'поза сезоном (трав.–вер.)', pm25_avg_non_heating FROM {DB}.bi_station_summary""")

ds_score_station = dataset("score_by_station", "Model vs baseline by station", f"""
SELECT scope AS station_name, 'модель (GBT)' AS predictor, model_mae AS mae
FROM {DB}.bi_model_scorecard WHERE split = 'test' AND NOT is_overall
UNION ALL
SELECT scope, 'базова: завтра = сьогодні', baseline_mae
FROM {DB}.bi_model_scorecard WHERE split = 'test' AND NOT is_overall""")

ds_scorecard = dataset("scorecard", "Scorecard", f"""
SELECT split, scope, city, model_mae, baseline_mae, improvement_pct, model_rmse, baseline_rmse
FROM {DB}.bi_model_scorecard
ORDER BY split, is_overall DESC, improvement_pct DESC""")

ds_scatter = dataset("forecast_points", "Forecast vs actual", f"""
SELECT station_name, ROUND(pm25_actual, 1) AS pm25_actual, ROUND(pm25_model, 1) AS pm25_model
FROM {DB}.bi_forecast""")

ds_ts = dataset("forecast_series", "Forecast time series, busiest station", f"""
WITH pick AS (
  SELECT location_id FROM {DB}.bi_forecast
  GROUP BY location_id ORDER BY COUNT(*) DESC, location_id LIMIT 1
)
SELECT f.target_date, f.station_name, 'факт' AS series, ROUND(f.pm25_actual, 1) AS pm25 FROM {DB}.bi_forecast f JOIN pick USING (location_id)
UNION ALL
SELECT f.target_date, f.station_name, 'модель', ROUND(f.pm25_model, 1) FROM {DB}.bi_forecast f JOIN pick USING (location_id)
UNION ALL
SELECT f.target_date, f.station_name, 'базова', ROUND(f.pm25_baseline, 1) FROM {DB}.bi_forecast f JOIN pick USING (location_id)""")

ds_anom_station = dataset("anomaly_by_station", "PM2.5 anomaly flags by station and rule", f"""
SELECT station_name,
       CASE rule WHEN 'frozen_value' THEN 'завислі значення' WHEN 'sudden_jump' THEN 'різкий стрибок'
                 ELSE 'robust z-score' END AS rule_label,
       COUNT(*) AS flags
FROM {DB}.bi_anomalies
WHERE parameter = 'pm25'
GROUP BY station_name, rule""")

ds_anom_provider = dataset("anomaly_by_provider", "Flagged share by provider", f"""
SELECT CASE provider_type WHEN 'government' THEN 'державна станція' ELSE 'дешевий сенсор' END AS provider,
       CASE WHEN parameter = 'pm25' THEN 'PM2.5' ELSE 'усі параметри' END AS scope,
       ROUND(100 * SUM(n_flagged) / SUM(n_readings), 2) AS flagged_pct
FROM {DB}.bi_anomaly_rates
GROUP BY provider_type, CASE WHEN parameter = 'pm25' THEN 'PM2.5' ELSE 'усі параметри' END""")

ds_quarantine = dataset("quarantine", "Quarantine by rule", f"""
SELECT dq_rule, dq_reason, SUM(n_rows) AS n_rows
FROM {DB}.bi_quarantine_summary
GROUP BY dq_rule, dq_reason
ORDER BY n_rows DESC""")

ds_checks = dataset("dq_checks", "Latest data-quality checks", f"""
SELECT checked_table, rule, n_checked, n_failed, status, checked_at
FROM {DB}.bi_dq_checks
ORDER BY CASE status WHEN 'FAIL' THEN 1 WHEN 'WARN' THEN 2 ELSE 3 END, checked_table, rule""")

provider_color = categorical("provider", "Тип станції")

# --------------------------------------------------------------------------
# Page 1: air quality and WHO guideline (Q1)
# --------------------------------------------------------------------------
p1 = Page("air_quality", "1 · Якість повітря і норма ВООЗ")
p1.text([
    "## Як часто повітря гірше за денну норму ВООЗ для PM2.5?",
    "Дані OpenAQ, державні станції та дешеві сенсори в Польщі й Чехії. Перевищення: середній PM2.5 за добу понад 15 µg/m³ "
    "(норма ВООЗ 2021). Рахуємо тільки повні дні станції, тобто ≥ 18 годин вимірювань.",
], 0, 0, 6, 2)
p1.chart(ds_kpi, ["stations"], counter("stations", "станцій", "Станцій у вибірці"), 0, 2, 1, 2)
p1.chart(ds_kpi, ["valid_station_days"], counter("valid_station_days", "днів", "Повних станціє-днів"), 1, 2, 1, 2)
p1.chart(ds_kpi, ["who_exceed_pct"], counter("who_exceed_pct", "%", "Днів понад норму ВООЗ, %"), 2, 2, 2, 2)
p1.chart(ds_kpi, ["pm25_avg"], counter("pm25_avg", "µg/m³", "Середній PM2.5, µg/m³",
                                       "Довгострокова норма ВООЗ: 5 µg/m³."), 4, 2, 2, 2)
p1.chart(ds_station, ["station_name", "provider", "who_exceed_pct"],
         bar(("station_name", "Станція"), ("who_exceed_pct", "Днів понад норму, %"),
             "Частка днів понад норму ВООЗ по станціях", color=provider_color, horizontal=True),
         0, 4, 3, 6)
p1.chart(ds_monthly, ["city", "month_start", "pm25_avg"],
         line(("month_start", "Місяць"), ("pm25_avg", "Середній PM2.5, µg/m³"),
              "Помісячний PM2.5 по містах", x_type="temporal", color=categorical("city", "Місто")),
         3, 4, 3, 6)
p1.chart(ds_season, ["season_label", "who_exceed_pct"],
         bar(("season_label", "Сезон"), ("who_exceed_pct", "Днів понад норму, %"),
             "Перевищення по сезонах"), 0, 10, 2, 5)
p1.chart(ds_weekday, ["weekday_label", "pm25_avg"],
         bar(("weekday_label", "День тижня"), ("pm25_avg", "Середній PM2.5, µg/m³"),
             "PM2.5 за днями тижня", "1 = понеділок, дати в UTC."), 2, 10, 2, 5)
p1.chart(ds_hour, ["hour_local", "period", "pm25_avg"],
         line(("hour_local", "Година (місцевий час)"), ("pm25_avg", "Середній PM2.5, µg/m³"),
              "Добовий профіль PM2.5", "Місцевий час CET/CEST.", x_type="quantitative",
              color=categorical("period", "Період")),
         4, 10, 2, 5)

# --------------------------------------------------------------------------
# Page 2: heating season (Q2)
# --------------------------------------------------------------------------
p2 = Page("heating", "2 · Опалювальний сезон")
p2.text([
    "## Наскільки опалювальний сезон погіршує повітря?",
    "Опалювальний сезон: жовтень–квітень (те саме визначення, що й у фічах моделі). "
    "heating ratio = середній PM2.5 у сезоні / поза ним; 2.0 означає вдвічі брудніше повітря.",
], 0, 0, 6, 2)
p2.chart(ds_heating, ["station_name", "period", "pm25_avg"],
         bar(("station_name", "Станція"), ("pm25_avg", "Середній PM2.5, µg/m³"),
             "PM2.5 у сезоні та поза ним", color=categorical("period", "Період"), stack="group"),
         0, 2, 6, 6)
p2.chart(ds_station, ["station_name", "city", "country", "provider", "valid_days", "who_exceed_days", "who_exceed_pct",
                      "pm25_avg", "times_who_annual_guideline", "pm25_avg_heating", "pm25_avg_non_heating",
                      "heating_ratio", "pm25_worst_day"],
         table([("station_name", "Станція"), ("city", "Місто"), ("country", "Країна"), ("provider", "Тип"),
                ("valid_days", "Повних днів"), ("who_exceed_days", "Днів понад норму"),
                ("who_exceed_pct", "Понад норму, %"), ("pm25_avg", "Середній PM2.5"),
                ("times_who_annual_guideline", "× норми 5 µg/m³"), ("pm25_avg_heating", "У сезоні"),
                ("pm25_avg_non_heating", "Поза сезоном"), ("heating_ratio", "Heating ratio"),
                ("pm25_worst_day", "Найгірший день")],
               "Підсумок по станціях"),
         0, 8, 6, 5)

# --------------------------------------------------------------------------
# Page 3: forecast (Q3)
# --------------------------------------------------------------------------
p3 = Page("forecast", "3 · Прогноз на завтра")
p3.text([
    "## Чи прогнозує модель PM2.5 на завтра краще, ніж «завтра = сьогодні»?",
    "Spark ML GBTRegressor на лагах, ковзному середньому та календарних ознаках, тестовий період (останні 20 % днів). "
    "Модель і метрики залоговані в MLflow, модель зареєстрована в Unity Catalog.",
], 0, 0, 6, 2)
p3.chart(ds_kpi, ["model_mae"], counter("model_mae", "µg/m³", "MAE моделі (test)"), 0, 2, 2, 2)
p3.chart(ds_kpi, ["baseline_mae"], counter("baseline_mae", "µg/m³", "MAE базової (test)"), 2, 2, 2, 2)
p3.chart(ds_kpi, ["improvement_pct"], counter("improvement_pct", "%", "Модель краща на, %"), 4, 2, 2, 2)
p3.chart(ds_score_station, ["station_name", "predictor", "mae"],
         bar(("station_name", "Станція"), ("mae", "MAE, µg/m³"), "MAE по станціях: модель vs базова",
             color=categorical("predictor", "Прогноз"), stack="group"),
         0, 4, 3, 6)
p3.chart(ds_scatter, ["station_name", "pm25_actual", "pm25_model"],
         {"version": 3, "widgetType": "scatter",
          "encodings": {"x": {"fieldName": "pm25_actual", "scale": {"type": "quantitative"}, "displayName": "Факт, µg/m³"},
                        "y": {"fieldName": "pm25_model", "scale": {"type": "quantitative"}, "displayName": "Прогноз, µg/m³"},
                        "color": categorical("station_name", "Станція")},
          "frame": frame("Прогноз vs факт", "Ідеальна модель лежить на діагоналі.")},
         3, 4, 3, 6)
p3.chart(ds_ts, ["target_date", "series", "pm25"],
         line(("target_date", "Дата"), ("pm25", "PM2.5, µg/m³"), "Факт, модель і базова на одній станції",
              "Станція з найбільшою кількістю тестових днів.", x_type="temporal",
              color=categorical("series", "Ряд")),
         0, 10, 6, 5)
p3.chart(ds_scorecard, ["split", "scope", "city", "model_mae", "baseline_mae", "improvement_pct", "model_rmse", "baseline_rmse"],
         table([("split", "Вибірка"), ("scope", "Станція"), ("city", "Місто"), ("model_mae", "MAE модель"),
                ("baseline_mae", "MAE базова"), ("improvement_pct", "Краще на, %"), ("model_rmse", "RMSE модель"),
                ("baseline_rmse", "RMSE базова")], "Усі метрики (valid і test)"),
         0, 15, 6, 5)

# --------------------------------------------------------------------------
# Page 4: data quality and sensor anomalies (Q4)
# --------------------------------------------------------------------------
p4 = Page("quality", "4 · Якість даних і аномалії")
p4.text([
    "## Яким сенсорам можна довіряти?",
    "Два рівні: правила якості в Silver відкидають неможливі значення в карантин, а детектор у Gold позначає "
    "підозрілі, але можливі показання: завислі значення, різкі стрибки, robust z-score.",
], 0, 0, 6, 2)
p4.chart(ds_kpi, ["pm25_flagged_pct"], counter("pm25_flagged_pct", "%", "Позначених показань PM2.5, %"), 0, 2, 2, 2)
p4.chart(ds_anom_provider, ["provider", "scope", "flagged_pct"],
         bar(("provider", "Тип станції"), ("flagged_pct", "Позначено, %"), "Аномалії: державні станції vs дешеві сенсори",
             color=categorical("scope", "Показники"), stack="group"),
         2, 2, 4, 5)
p4.chart(ds_anom_station, ["station_name", "rule_label", "flags"],
         bar(("station_name", "Станція"), ("flags", "Позначених показань PM2.5"), "Аномалії PM2.5 по станціях і правилах",
             color=categorical("rule_label", "Правило"), stack="stack", horizontal=True),
         0, 7, 6, 6)
p4.chart(ds_quarantine, ["dq_rule", "dq_reason", "n_rows"],
         table([("dq_rule", "Правило"), ("dq_reason", "Причина"), ("n_rows", "Рядків")], "Карантин Silver"),
         0, 13, 3, 5)
p4.chart(ds_checks, ["checked_table", "rule", "n_checked", "n_failed", "status", "checked_at"],
         table([("checked_table", "Таблиця"), ("rule", "Перевірка"), ("n_checked", "Перевірено"),
                ("n_failed", "Не пройшло"), ("status", "Статус"), ("checked_at", "Коли")],
               "Останні перевірки якості (dq_audit)"),
         3, 13, 3, 5)

out = Path(sys.argv[2]) if len(sys.argv) > 2 else Path(__file__).with_name("airwatch.lvdash.json")
out.write_text(json.dumps({"datasets": datasets, "pages": pages}, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"wrote {out} ({len(datasets)} datasets, {sum(len(p['layout']) for p in pages)} widgets)")
