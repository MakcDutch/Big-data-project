# Databricks notebook source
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
