# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------
from datetime import datetime, timezone
from uuid import uuid4
from src.airwatch.quality import LIMITS, MEASUREMENT, MEASUREMENT_KEY, QUARANTINE

run_id = args["run_id"] or uuid4().hex
silver = spark.table(table("silver_measurements"))
stations = spark.table(table("dim_station"))
selected = stations.filter("is_selected")
quarantine = spark.table(table("silver_quarantine"))
names = ("bronze_measurements", "dim_station", "silver_measurements", "silver_quarantine")


def fingerprint(name):
    frame = spark.table(table(name))
    row = frame.agg(F.count("*").alias("rows"),
                    F.sum(F.xxhash64(*frame.columns).cast("decimal(38,0)")).cast("string").alias("hash")).first()
    return row.asDict()


fingerprints = {name: fingerprint(name) for name in names}
silver_count = fingerprints["silver_measurements"]["rows"]
selected_count = selected.count()
quarantine_count = fingerprints["silver_quarantine"]["rows"]
audit = []


def record(name, rule, checked, failed, blocking=True):
    audit.append((run_id, name, rule, checked, failed, ("FAIL" if blocking else "WARN") if failed else "PASS"))


record("dim_station", "minimum_selected", selected_count, int(selected_count < (5 if sample_mode else 1)))
record("dim_station", "city_cap", selected_count,
       selected.groupBy("country", "city").count().filter(F.col("count") > city_cap).count())
record("dim_station", "required_metadata", selected_count,
       selected.filter("lat IS NULL OR lon IS NULL OR city IS NULL OR provider_type NOT IN ('government', 'low_cost')").count())
record("silver_measurements", "unique_measurement", silver_count,
       silver.groupBy(*MEASUREMENT_KEY).count().filter("count > 1").count())
record("silver_measurements", "selected_stations_only", silver_count,
       silver.join(selected.select("location_id"), "location_id", "left_anti").count())
record("silver_measurements", "all_selected_stations_present", selected_count,
       selected.join(silver.select("location_id").distinct(), "location_id", "left_anti").count())

last_day = date.fromordinal(end.toordinal() - 1)
expected = (end - start).days * 24
month_count = (last_day.year - start.year) * 12 + last_day.month - start.month + 1
profile = (silver.filter("parameter = 'pm25'").groupBy("location_id").agg(
    F.countDistinct(F.date_trunc("hour", "ts_utc")).alias("n_hours"),
    F.min(F.to_date("ts_utc")).alias("first_day"), F.max(F.to_date("ts_utc")).alias("last_day"),
    F.countDistinct(F.date_trunc("month", "ts_utc")).alias("months")))
profile = selected.select("location_id", "coverage_pct").join(profile, "location_id", "left")
record("silver_measurements", "pm25_coverage_and_activity", selected_count,
       profile.filter(F.col("n_hours").isNull() | (F.col("n_hours") * 100 < 70 * expected)
                      | (F.col("first_day") != F.lit(start)) | (F.col("last_day") != F.lit(last_day))
                      | (F.col("months") != month_count)
                      | (F.abs(F.col("coverage_pct") - F.col("n_hours") * (100. / expected)) > 1e-8)).count())
record("silver_measurements", "pm25_missing_hours", selected_count * expected,
       selected_count * expected - sum(row.n_hours or 0 for row in profile.select("n_hours").collect()), False)

limits = spark.createDataFrame([(key, *value) for key, value in LIMITS.items()],
                               "parameter string, expected_unit string, low double, high double")
bad = (silver.join(limits, "parameter", "left")
       .filter(F.col("expected_unit").isNull() | ~F.col("unit").eqNullSafe(F.col("expected_unit"))
               | F.col("location_id").isNull() | F.col("sensor_id").isNull() | (F.col("sensor_id") < 1)
               | F.col("ts_utc").isNull() | (F.col("ts_utc") < F.lit(str(start)).cast("timestamp"))
               | (F.col("ts_utc") >= F.lit(str(end)).cast("timestamp")) | F.col("value").isNull()
               | F.isnan("value") | (F.col("value") < F.col("low")) | (F.col("value") > F.col("high"))))
record("silver_measurements", "canonical_values", silver_count, bad.count())
counts = {row.dq_rule: row["count"] for row in quarantine.groupBy("dq_rule").count().collect()}
for rule in QUARANTINE:
    record("silver_quarantine", rule, quarantine_count, counts.get(rule, 0), False)

if args["rerun_baseline"]:
    baseline = json.loads(args["rerun_baseline"])
    record("silver_measurements", "rerun_unchanged", len(names),
           sum(baseline.get(name) != fingerprints[name] for name in names))

target = table("dq_audit")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {target} (
    run_id STRING, `table` STRING, rule STRING, n_checked BIGINT, n_failed BIGINT,
    status STRING, checked_at TIMESTAMP) USING DELTA""")
audit_rows = spark.createDataFrame(audit, "run_id string, `table` string, rule string, n_checked long, n_failed long, status string")
audit_rows.withColumn("checked_at", F.lit(datetime.now(timezone.utc))).createOrReplaceTempView("p1_audit_rows")
spark.sql(f"""MERGE INTO {target} AS target USING p1_audit_rows AS source
    ON target.run_id = source.run_id AND target.`table` = source.`table` AND target.rule = source.rule
    WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

failures = [row[2] for row in audit if row[-1] == "FAIL"]
if failures:
    raise RuntimeError(f"Blocking quality checks failed for {scope}: {', '.join(failures)}. See {target}, run {run_id}")

result = {"scope": scope, "run_id": run_id, "fingerprints": fingerprints,
          "dq_audit": spark.table(target).count(), "blocking_failures": failures, "quarantine": counts,
          "selected": [row.asDict() for row in selected.select("location_id", "coverage_pct").orderBy("location_id").collect()]}
if sample_mode:
    sample_path = f"{root}/handoffs/{scope}"
    silver.select(*MEASUREMENT).write.mode("overwrite").parquet(f"{sample_path}/silver_measurements")
    selected.write.mode("overwrite").parquet(f"{sample_path}/dim_station")
    result["sample_path"] = sample_path

if args["benchmark"].lower() == "true":
    from src.airwatch.benchmark import benchmark

    result["benchmark"] = benchmark(spark, dbutils, silver, root, table, run_id, result["selected"][0]["location_id"])

dbutils.notebook.exit(json.dumps(result))
