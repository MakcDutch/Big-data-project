# Databricks notebook source
# Gold aggregates and forecasting features. Parameters are widgets so the
# notebook can run independently before the full project job exists.
from pathlib import Path
import sys

notebook_workspace_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
notebook_path = Path(notebook_workspace_path)
if not str(notebook_path).startswith("/Workspace/"):
    notebook_path = Path("/Workspace") / str(notebook_path).lstrip("/")
repo = notebook_path.parent.parent
if not (repo / "src/airwatch/gold.py").is_file():
    raise FileNotFoundError(f"Could not locate project source from {notebook_workspace_path}")
sys.path.insert(0, str(repo))

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "airwatch")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
dbutils.widgets.text("silver_path", "")
source = f"{catalog}.{schema}.silver_measurements"
daily_target = f"{catalog}.{schema}.gold_daily_station"
features_target = f"{catalog}.{schema}.gold_features"

from src.airwatch.gold import build_daily_station, build_features

silver_path = dbutils.widgets.get("silver_path").strip()
silver = spark.read.parquet(silver_path) if silver_path else spark.table(source)
daily = build_daily_station(silver)
features = build_features(daily)
daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(daily_target)
features.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(features_target)
