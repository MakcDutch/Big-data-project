# Databricks notebook source
# Gold aggregates and forecasting features. Parameters are widgets so the
# notebook can run independently before the full project job exists.
%run ./00_config

source = f"{catalog}.{schema}.silver_measurements"
daily_target = f"{catalog}.{schema}.gold_daily_station"
features_target = f"{catalog}.{schema}.gold_features"

from airwatch.gold import build_daily_station, build_features

silver = spark.table(source)
daily = build_daily_station(silver)
features = build_features(daily)
daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(daily_target)
features.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(features_target)
