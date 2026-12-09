# Databricks notebook source
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "airwatch")
dbutils.widgets.text("frozen_hours", "6")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

from airwatch.gold import build_anomalies

result = build_anomalies(
    spark.table(f"{catalog}.{schema}.silver_measurements"),
    frozen_hours=int(dbutils.widgets.get("frozen_hours")),
)
result.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{catalog}.{schema}.gold_anomalies"
)
