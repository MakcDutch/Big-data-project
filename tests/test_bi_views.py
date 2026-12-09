"""Run sql/bi_views.sql and the headline queries on a small synthetic lakehouse.

Gold tables are produced with the real Gold code (src/airwatch/gold.py), so the
test also checks that the BI layer matches Yaropolk's output contract.
"""
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from src.airwatch.analysis import bi_statements, create_bi_views, headline_queries, qualified
from src.airwatch.gold import build_anomalies, build_daily_station

REPO = Path(__file__).resolve().parents[1]
DB = "airwatch_test"
SELECTED, OTHER, NOT_SELECTED = 101, 202, 303


def hourly(station, sensor, day, hours, value, parameter="pm25"):
    start = datetime(2025, 1, 1) + timedelta(days=day)
    return [(station, sensor, parameter, "µg/m³", start + timedelta(hours=h), float(value)) for h in range(hours)]


@pytest.fixture(scope="module")
def lakehouse(spark):
    spark.sql(f"DROP DATABASE IF EXISTS {DB} CASCADE")
    spark.sql(f"CREATE DATABASE {DB}")
    rows = []
    # Station 101: day 0 full and above WHO, day 1 full and below, day 2 incomplete but high.
    rows += hourly(SELECTED, 1, 0, 24, 20)
    rows += hourly(SELECTED, 1, 1, 24, 10)
    rows += hourly(SELECTED, 1, 2, 10, 40)
    # Summer day (non-heating season) for station 101.
    rows += [(SELECTED, 1, "pm25", "µg/m³", datetime(2025, 7, 1, h), 5.0) for h in range(24)]
    # Station 202: one full clean day plus NO2 readings.
    rows += hourly(OTHER, 2, 0, 24, 8)
    rows += hourly(OTHER, 3, 0, 24, 30, parameter="no2")
    # Station 303 is not selected and must never reach BI.
    rows += hourly(NOT_SELECTED, 4, 0, 24, 99)
    silver = spark.createDataFrame(
        rows, "location_id long, sensor_id long, parameter string, unit string, ts_utc timestamp, value double")
    silver.write.mode("overwrite").saveAsTable(f"{DB}.silver_measurements")

    spark.createDataFrame([
        (SELECTED, "Kraków, test", 50.0, 19.9, "PL", "Kraków", "government", 91.2345, True),
        (OTHER, "Prague, test", 50.0, 14.4, "CZ", "Prague", "low_cost", 80.0, True),
        (NOT_SELECTED, "Other", 52.0, 21.0, "PL", "Warszawa", "government", 40.0, False),
    ], "location_id long, name string, lat double, lon double, country string, city string, "
       "provider_type string, coverage_pct double, is_selected boolean"
    ).write.mode("overwrite").saveAsTable(f"{DB}.dim_station")

    spark.createDataFrame([
        (SELECTED, 1, "pm25", "µg/m³", datetime(2025, 1, 5), -3.0, "negative_value", "Negative concentration"),
        (None, None, "pm25", "µg/m³", datetime(2025, 1, 5), 1.0, "bad_key", "Invalid station"),
    ], "location_id long, sensor_id long, parameter string, unit string, ts_utc timestamp, value double, "
       "dq_rule string, dq_reason string").write.mode("overwrite").saveAsTable(f"{DB}.silver_quarantine")

    spark.createDataFrame([
        ("r1", "silver_measurements", "unique_measurement", 10, 1, "FAIL", datetime(2025, 1, 1)),
        ("r2", "silver_measurements", "unique_measurement", 10, 0, "PASS", datetime(2025, 2, 1)),
    ], "run_id string, `table` string, rule string, n_checked long, n_failed long, status string, "
       "checked_at timestamp").write.mode("overwrite").saveAsTable(f"{DB}.dq_audit")

    build_daily_station(silver).write.mode("overwrite").saveAsTable(f"{DB}.gold_daily_station")
    build_anomalies(silver).write.mode("overwrite").saveAsTable(f"{DB}.gold_anomalies")

    version = f"{DB}.pm25_forecaster:1"
    spark.createDataFrame([
        (SELECTED, datetime(2025, 1, 1).date(), 10.0, 12.0, 20.0, version),
        (OTHER, datetime(2025, 1, 1).date(), 8.0, 9.0, 7.0, version),
    ], "location_id long, date date, y_true double, y_pred double, y_pred_baseline double, model_version string"
    ).write.mode("overwrite").saveAsTable(f"{DB}.gold_predictions")
    spark.createDataFrame([
        (version, "test", "model_mae", 1.5), (version, "test", "baseline_mae", 5.5),
        (version, "test", "model_rmse", 1.6), (version, "test", "baseline_rmse", 7.1),
        (version, "test", f"station:{SELECTED}:model_mae", 2.0),
        (version, "test", f"station:{SELECTED}:baseline_mae", 10.0),
        (version, "test", f"station:{OTHER}:model_mae", 1.0),
        (version, "test", f"station:{OTHER}:baseline_mae", 1.0),
        (version, "valid", "model_mae", 3.0), (version, "valid", "baseline_mae", 4.0),
    ], "model_version string, split string, metric string, value double"
    ).write.mode("overwrite").saveAsTable(f"{DB}.gold_model_metrics")

    create_bi_views(spark, REPO, DB)
    return spark


def test_statement_split_and_names():
    text = (REPO / "sql/bi_views.sql").read_text(encoding="utf-8")
    statements = bi_statements(text, "workspace.airwatch")
    assert len(statements) == 11
    assert all("{db}" not in s for s in statements)
    assert all(s.startswith("CREATE OR REPLACE VIEW workspace.airwatch.bi_") for s in statements)


def test_qualified_rejects_injection():
    assert qualified("workspace", "airwatch") == "workspace.airwatch"
    with pytest.raises(ValueError):
        qualified("workspace", "airwatch; DROP TABLE x")


def test_only_selected_stations(lakehouse):
    ids = {r.location_id for r in lakehouse.table(f"{DB}.bi_station").collect()}
    assert ids == {SELECTED, OTHER}
    assert NOT_SELECTED not in {r.location_id for r in lakehouse.table(f"{DB}.bi_hourly_pm25").collect()}


def test_who_exceedance_uses_valid_days_only(lakehouse):
    days = {r.date.isoformat(): r for r in lakehouse.table(f"{DB}.bi_daily_pm25")
            .filter(f"location_id = {SELECTED}").collect()}
    assert days["2025-01-01"].exceeds_who and days["2025-01-01"].is_valid_day
    assert not days["2025-01-02"].exceeds_who
    assert not days["2025-01-03"].is_valid_day and not days["2025-01-03"].exceeds_who
    assert days["2025-01-01"].heating_season and not days["2025-07-01"].heating_season
    assert days["2025-01-01"].weekday_num == 3  # 2025-01-01 was a Wednesday


def test_station_summary(lakehouse):
    row = lakehouse.table(f"{DB}.bi_station_summary").filter(f"location_id = {SELECTED}").first()
    assert row.valid_days == 3 and row.who_exceed_days == 1
    assert row.who_exceed_pct == pytest.approx(33.3)
    assert row.pm25_avg_heating == pytest.approx(15.0)
    assert row.pm25_avg_non_heating == pytest.approx(5.0)
    assert row.heating_ratio == pytest.approx(3.0)


def test_local_hour_is_cet(lakehouse):
    first = lakehouse.table(f"{DB}.bi_hourly_pm25").filter(
        f"location_id = {SELECTED} AND ts_utc = TIMESTAMP'2025-01-01 23:00:00'").first()
    assert first.hour_local == 0  # UTC+1 in winter


def test_model_scorecard(lakehouse):
    rows = {(r.split, r.location_id): r for r in lakehouse.table(f"{DB}.bi_model_scorecard").collect()}
    overall = rows[("test", None)]
    assert overall.is_overall and overall.scope == "All stations"
    assert overall.improvement_pct == pytest.approx(72.7)
    assert rows[("test", SELECTED)].improvement_pct == pytest.approx(80.0)
    assert rows[("test", OTHER)].improvement_pct == pytest.approx(0.0)


def test_anomaly_rates_count_each_reading_once(lakehouse):
    rates = lakehouse.table(f"{DB}.bi_anomaly_rates")
    flagged_rows = lakehouse.table(f"{DB}.gold_anomalies").join(
        lakehouse.table(f"{DB}.bi_station").select("location_id"), "location_id")
    distinct_flagged = flagged_rows.select("location_id", "parameter", "sensor_id", "ts_utc").distinct().count()
    assert rates.agg({"n_flagged": "sum"}).first()[0] == distinct_flagged
    assert all(0 <= r.flagged_pct <= 100 for r in rates.collect())


def test_quality_views(lakehouse):
    q = {r.dq_rule: r for r in lakehouse.table(f"{DB}.bi_quarantine_summary").collect()}
    assert q["negative_value"].station_name == "Kraków, test" and q["bad_key"].station_name is None
    checks = lakehouse.table(f"{DB}.bi_dq_checks").collect()
    assert len(checks) == 1 and checks[0].status == "PASS"


def test_headline_queries_run(lakehouse):
    results = {name: lakehouse.sql(sql).collect() for name, sql in headline_queries(DB).items()}
    q1 = results["q1_overall"][0]
    assert q1.stations == 2 and q1.valid_station_days == 4 and q1.who_exceed_days == 1
    q2 = results["q2_heating"][0]
    assert q2.share_of_exceed_days_in_heating_pct == pytest.approx(100.0)
    assert results["q3_test_detail"][0].stations_model_better == 1
    assert results["q3_test_detail"][0].model_closer_pct == pytest.approx(50.0)
    assert results["q4_overall"][0].quarantined_rows == 2


def test_dashboard_datasets_run(lakehouse, tmp_path):
    import json
    import subprocess
    import sys

    out = tmp_path / "dash.json"
    subprocess.run([sys.executable, str(REPO / "dashboard/build_dashboard.py"), DB, str(out)], check=True)
    spec = json.loads(out.read_text(encoding="utf-8"))
    names = {d["name"] for d in spec["datasets"]}
    for ds in spec["datasets"]:
        frame = lakehouse.sql("\n".join(ds["queryLines"]))
        columns = set(frame.columns)
        frame.collect()
        for page in spec["pages"]:
            for item in page["layout"]:
                for query in item["widget"].get("queries", []):
                    if query["query"]["datasetName"] == ds["name"]:
                        assert {f["name"] for f in query["query"]["fields"]} <= columns, (ds["name"], columns)
    used = {q["query"]["datasetName"] for p in spec["pages"] for i in p["layout"] for q in i["widget"].get("queries", [])}
    assert used == names
