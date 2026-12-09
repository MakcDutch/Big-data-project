# Databricks notebook source
# MAGIC %run ./00_config

dbutils.widgets.text("frozen_hours", "6")
dbutils.widgets.text("jump_threshold", "25.0")
dbutils.widgets.text("robust_z_threshold", "3.5")
dbutils.widgets.text("silver_path", "")

from src.airwatch.gold import build_anomalies

result = build_anomalies(
    (spark.read.parquet(dbutils.widgets.get("silver_path").strip())
     if dbutils.widgets.get("silver_path").strip()
     else spark.table(f"{catalog}.{schema}.silver_measurements")),
    frozen_hours=int(dbutils.widgets.get("frozen_hours")),
    jump_threshold=float(dbutils.widgets.get("jump_threshold")),
    robust_z_threshold=float(dbutils.widgets.get("robust_z_threshold")),
)
result.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{catalog}.{schema}.gold_anomalies"
)
