"""Transform Silver air quality measurements into Gold tables.

These functions use the Spark DataFrame API and can run in Databricks notebooks.
They expect Silver timestamps in UTC and numeric values in a consistent unit.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _require_columns(frame: DataFrame, required: set[str], operation: str) -> None:
    missing = sorted(required - set(frame.columns))
    if missing:
        raise ValueError(f"{operation} requires columns: {', '.join(missing)}")


def _is_pm25(column: str = "parameter"):
    """Recognize OpenAQ's normalized ``pm25`` and common display spellings."""
    normalized = F.lower(F.regexp_replace(F.trim(F.col(column)), r"[ ._-]", ""))
    return normalized == "pm25"


def build_daily_station(silver: DataFrame) -> DataFrame:
    """Aggregate hourly Silver measurements by station, date, and parameter."""
    _require_columns(
        silver, {"location_id", "parameter", "ts_utc", "value"}, "build_daily_station"
    )
    hourly = silver.withColumn("ts_utc", F.to_timestamp("ts_utc"))
    hourly = hourly.withColumn("date", F.to_date("ts_utc"))
    daily = hourly.groupBy("location_id", "date", "parameter").agg(
        F.avg("value").alias("mean_value"),
        F.max("value").alias("max_value"),
        F.countDistinct(F.date_trunc("hour", "ts_utc")).alias("n_hours"),
    )
    return daily.withColumn(
        "exceeds_who",
        _is_pm25() &
        (F.col("mean_value") > F.lit(15.0)),
    )


def build_features(daily: DataFrame) -> DataFrame:
    """Create time-ordered PM2.5 features; target is the following calendar day."""
    pm = daily.filter(_is_pm25()).select(
        "location_id", "date", F.col("mean_value").alias("pm25_mean")
    )
    # A complete date spine prevents lag(1) from silently meaning "previous
    # observed day" when measurements are missing.
    bounds = pm.groupBy("location_id").agg(
        F.min("date").alias("first_date"), F.max("date").alias("last_date")
    )
    calendar = bounds.select(
        "location_id",
        F.explode(F.sequence("first_date", "last_date")).alias("date"),
    )
    panel = calendar.join(pm, ["location_id", "date"], "left")
    w = Window.partitionBy("location_id").orderBy("date")
    w7 = w.rowsBetween(-6, 0)
    return (
        panel
        .withColumn("lag_1", F.lag("pm25_mean", 1).over(w))
        .withColumn("lag_2", F.lag("pm25_mean", 2).over(w))
        .withColumn("lag_7", F.lag("pm25_mean", 7).over(w))
        .withColumn("rolling_mean_7d", F.avg("pm25_mean").over(w7))
        .withColumn("day_of_week", F.dayofweek("date"))
        .withColumn("month", F.month("date"))
        .withColumn(
            "heating_season",
            F.month("date").isin(10, 11, 12, 1, 2, 3, 4).cast("int"),
        )
        .withColumn("target_next_day", F.lead("pm25_mean", 1).over(w))
        .filter(F.col("target_next_day").isNotNull())
    )


def build_anomalies(silver: DataFrame, frozen_hours: int = 6,
                    jump_threshold: float = 25.0,
                    robust_z_threshold: float = 3.5) -> DataFrame:
    """Flag frozen runs, large hour-to-hour jumps, and station robust z-scores."""
    _require_columns(
        silver,
        {"location_id", "sensor_id", "parameter", "ts_utc", "value"},
        "build_anomalies",
    )
    if frozen_hours < 2:
        raise ValueError("frozen_hours must be at least 2")
    if jump_threshold <= 0:
        raise ValueError("jump_threshold must be positive")
    if robust_z_threshold <= 0:
        raise ValueError("robust_z_threshold must be positive")
    ordered = Window.partitionBy("location_id", "sensor_id", "parameter").orderBy("ts_utc")
    rows = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    base = silver.withColumn("ts_utc", F.to_timestamp("ts_utc"))
    base = base.withColumn("_prev", F.lag("value").over(ordered))
    base = base.withColumn("_prev_ts", F.lag("ts_utc").over(ordered))
    # A frozen run means identical hourly readings without time gaps. A gap or
    # out-of-order duplicate timestamp starts a fresh run.
    same_hour = F.col("ts_utc").cast("long") - F.col("_prev_ts").cast("long") == 3600
    base = base.withColumn(
        "_same_run",
        F.when((F.col("value") == F.col("_prev")) & same_hour, 0).otherwise(1),
    )
    base = base.withColumn("_run", F.sum("_same_run").over(rows))
    run_window = Window.partitionBy("location_id", "sensor_id", "parameter", "_run")
    base = base.withColumn("_run_len", F.count(F.lit(1)).over(run_window))
    station = Window.partitionBy("location_id", "parameter")
    base = base.withColumn("_median", F.percentile_approx("value", 0.5).over(station))
    base = base.withColumn("_mad", F.percentile_approx(F.abs(F.col("value") - F.col("_median")), 0.5).over(station))
    base = base.withColumn(
        "_robust_z",
        F.when(
            F.col("_mad") > 0,
            0.6745 * (F.col("value") - F.col("_median")) / F.col("_mad"),
        ).when(
            # With a zero MAD the standard score is undefined. Give nonmedian
            # readings a signed score at the configured cutoff so constant
            # sensors can still surface an isolated outlier.
            F.col("value") != F.col("_median"),
            F.signum(F.col("value") - F.col("_median")) * F.lit(robust_z_threshold),
        ).otherwise(F.lit(0.0)),
    )
    frozen = base.filter(F.col("_run_len") >= frozen_hours).select(
        "location_id", "sensor_id", "ts_utc", "parameter",
        F.lit("frozen_value").alias("rule"), F.col("_run_len").cast("double").alias("score"),
    )
    jumps = base.filter(F.abs(F.col("value") - F.col("_prev")) >= jump_threshold).select(
        "location_id", "sensor_id", "ts_utc", "parameter",
        F.lit("sudden_jump").alias("rule"),
        (F.col("value") - F.col("_prev")).cast("double").alias("score"),
    )
    robust = base.filter(F.abs(F.col("_robust_z")) >= robust_z_threshold).select(
        "location_id", "sensor_id", "ts_utc", "parameter",
        F.lit("robust_z_score").alias("rule"), F.col("_robust_z").alias("score"),
    )
    return frozen.unionByName(jumps).unionByName(robust)
