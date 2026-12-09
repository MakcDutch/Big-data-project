# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------
from datetime import timedelta
from src.airwatch.quality import LIMITS, MASS, MEASUREMENT, MEASUREMENT_KEY, MOLECULAR_WEIGHTS, QUARANTINE


def spark_map(values):
    return F.create_map(*[F.lit(element) for pair in values.items() for element in pair])


source_id = F.regexp_extract("_source_file", r"(?:location|loc)-(\d+)-\d{8}\.csv\.gz$", 1).cast("long")
file_day = F.regexp_extract("_source_file", r"-(\d{8})\.csv\.gz$", 1)
typed = (spark.table(table("bronze_measurements"))
         .withColumn("source_id", source_id)
         .filter(F.col("source_id").isin(station_ids))
         .withColumn("location_id", F.expr("try_cast(location_id as bigint)"))
         .withColumn("sensor_id", F.expr("try_cast(sensors_id as bigint)"))
         .withColumn("ts_utc", F.when(F.trim("datetime").rlike(r"(?i)(Z|[+-]\d{2}:?\d{2})$"),
                                    F.expr("try_cast(datetime as timestamp)")))
         .withColumn("parameter", F.lower(F.regexp_replace(F.trim("parameter"), r"[ ._-]", "")))
         .withColumn("raw_value", F.expr("try_cast(value as double)"))
         .withColumn("lat", F.expr("try_cast(lat as double)"))
         .withColumn("lon", F.expr("try_cast(lon as double)")))

in_window = ((F.col("ts_utc") >= F.lit(str(start)).cast("timestamp"))
             & (F.col("ts_utc") < F.lit(str(end)).cast("timestamp")))
typed = typed.filter(in_window | (F.col("ts_utc").isNull() & file_day.between(
    start.strftime("%Y%m%d"), (end - timedelta(days=1)).strftime("%Y%m%d"))))

parameter = F.col("parameter")
raw_value = F.col("raw_value")
unit = F.regexp_replace(F.lower(F.trim("units")), r"[\s^]", "")
unit = F.translate(unit, "µμ³", "uu3")
mass = parameter.isin(list(MASS))
mw = spark_map(MOLECULAR_WEIGHTS)[parameter]
normal_value = (F.when(mass & (unit == "ug/m3"), raw_value)
                .when(mass & (unit == "mg/m3"), raw_value * 1000)
                .when(mass & (unit == "ng/m3"), raw_value / 1000)
                .when(mw.isNotNull() & (unit == "ppm"), raw_value * mw * (1000 / 24.45))
                .when(mw.isNotNull() & (unit == "ppb"), raw_value * mw / 24.45)
                .when((parameter == "temperature") & unit.isin("c", "°c", "degc"), raw_value)
                .when((parameter == "temperature") & unit.isin("f", "°f", "degf"), (raw_value - 32) * (5 / 9))
                .when((parameter == "temperature") & (unit == "k"), raw_value - 273.15)
                .when((parameter == "relativehumidity") & (unit == "%"), raw_value)
                .when((parameter == "um003") & unit.isin("particles/cm3", "#/cm3", "count/cm3"), raw_value))

canonical_unit = spark_map({key: limit[0] for key, limit in LIMITS.items()})[parameter]
low = spark_map({key: limit[1] for key, limit in LIMITS.items()})[parameter]
high = spark_map({key: limit[2] for key, limit in LIMITS.items()})[parameter]
reason = (F.when(F.col("_rescued_data").isNotNull(), "bad_csv")
          .when(F.col("location_id").isNull() | (F.col("location_id") != F.col("source_id"))
                | F.col("sensor_id").isNull() | (F.col("sensor_id") < 1), "bad_key")
          .when(F.col("ts_utc").isNull(), "bad_timestamp")
          .when(canonical_unit.isNull(), "unknown_parameter")
          .when(raw_value.isNull() | F.isnan(raw_value) | (F.abs(raw_value) == float("inf")), "invalid_value")
          .when(normal_value.isNull(), "unknown_unit")
          .when((low == 0) & (normal_value < 0), "negative_value")
          .when((normal_value < low) | (normal_value > high), "out_of_range"))

classified = (typed.withColumn("dq_rule", reason)
              .withColumn("value", F.coalesce(normal_value, raw_value))
              .withColumn("unit", F.when(normal_value.isNotNull(), canonical_unit).otherwise(F.col("units"))))

# Materialize the normalization once for coverage, deduplication and both outputs.
stage = table("_p1_silver_stage")
(classified.select(*MEASUREMENT, "dq_rule", "source_id", "lat", "lon", "_source_file")
 .write.format("delta").mode("overwrite").saveAsTable(stage))

# COMMAND ----------
classified = spark.table(stage)
rank = Window.partitionBy(*MEASUREMENT_KEY).orderBy("value", "_source_file")
ranked = classified.filter(F.col("dq_rule").isNull()).withColumn("rank", F.row_number().over(rank))
valid = ranked.filter("rank = 1")
rejected = (classified.filter(F.col("dq_rule").isNotNull()).select(*MEASUREMENT, "dq_rule")
            .unionByName(ranked.filter("rank > 1").select(*MEASUREMENT, F.lit("duplicate").alias("dq_rule"))))
quarantine = rejected.withColumn("dq_reason", spark_map(QUARANTINE)[F.col("dq_rule")])

metadata = spark.createDataFrame(
    [(row["location_id"], row["name"], row["country"], row["city"], row["provider_type"]) for row in station_records],
    "location_id long, name string, country string, city string, provider_type string",
)
hours = (end - start).days * 24
last_day = end - timedelta(days=1)
month_count = (last_day.year - start.year) * 12 + last_day.month - start.month + 1
pm = valid.filter("parameter = 'pm25'")
coverage = pm.groupBy("location_id").agg(
    F.countDistinct(F.date_trunc("hour", "ts_utc")).alias("hours"),
    F.min(F.to_date("ts_utc")).alias("first_day"), F.max(F.to_date("ts_utc")).alias("last_day"),
    F.countDistinct(F.date_trunc("month", "ts_utc")).alias("months"),
)
coords = (classified.withColumn("location_id", F.col("source_id"))
          .filter(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180))
          .groupBy("location_id").agg(F.min(F.struct("_source_file", "lat", "lon")).alias("coords"))
          .select("location_id", "coords.lat", "coords.lon"))
stations = (metadata.join(coverage, "location_id", "left").join(coords, "location_id", "left")
            .withColumn("coverage_pct", F.coalesce(F.col("hours") * (100. / hours), F.lit(0.))))
eligible = stations.filter((F.col("coverage_pct") >= 70) & (F.col("first_day") == F.lit(start))
                           & (F.col("last_day") == F.lit(last_day)) & (F.col("months") == month_count)
                           & F.col("lat").isNotNull() & F.col("lon").isNotNull())
by_city = Window.partitionBy("country", "city").orderBy(F.desc("coverage_pct"), "location_id")
selected = eligible.withColumn("city_rank", F.row_number().over(by_city)).filter(F.col("city_rank") <= city_cap)
if sample_mode:
    selected = selected.orderBy("city_rank", F.desc("coverage_pct"), "location_id").limit(5)
selected_ids = [row.location_id for row in selected.select("location_id").collect()]
if len(selected_ids) < (5 if sample_mode else 1):
    raise RuntimeError(f"Only {len(selected_ids)} stations met the period, PM2.5 coverage and city rules for {scope}")

dim = stations.select("location_id", "name", "lat", "lon", "country", "city", "provider_type", "coverage_pct",
                      F.col("location_id").isin(selected_ids).alias("is_selected"))
silver = valid.filter(F.col("location_id").isin(selected_ids)).select(*MEASUREMENT)
for name, frame in (("dim_station", dim), ("silver_quarantine", quarantine), ("silver_measurements", silver)):
    frame.write.format("delta").mode("overwrite").saveAsTable(table(name))
spark.sql(f"DROP TABLE {stage}")
dbutils.notebook.exit(json.dumps({"scope": scope, "selected_ids": sorted(selected_ids)}))
