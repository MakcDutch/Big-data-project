# Databricks notebook source
%run ./00_config

dbutils.widgets.text("frozen_hours", "6")

from airwatch.gold import build_anomalies

result = build_anomalies(
    spark.table(f"{catalog}.{schema}.silver_measurements"),
    frozen_hours=int(dbutils.widgets.get("frozen_hours")),
)
result.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{catalog}.{schema}.gold_anomalies"
)
