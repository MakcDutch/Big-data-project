# Databricks notebook source
import json
from datetime import date
from pathlib import Path
import re
import sys

from pyspark.sql import Window, functions as F, types as T

# Serverless compute does not guarantee the process working directory. Resolve
# the Git-folder root from this notebook's absolute Workspace path instead.
notebook_workspace_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
notebook_path = Path(notebook_workspace_path)
if not str(notebook_path).startswith("/Workspace/"):
    notebook_path = Path("/Workspace") / str(notebook_path).lstrip("/")
repo = notebook_path.parent.parent
if not (repo / "src/airwatch/archive.py").is_file():
    raise FileNotFoundError(f"Could not locate the project src directory from {notebook_workspace_path}")
sys.path.insert(0, str(repo))
from src.airwatch.archive import load_stations

settings = {
    "catalog": "workspace", "schema": "airwatch", "countries": "PL,CZ",
    "date_from": "2025-01-01", "date_to": "2026-11-01", "city_cap": "2",
    "source_mode": "auto", "volume": "raw", "metadata_path": "", "files_per_trigger": "",
    "sample_mode": "false", "run_id": "", "benchmark": "false",
    "rerun_baseline": "",
}
for key, default in settings.items():
    dbutils.widgets.text(key, default)
args = {key: dbutils.widgets.get(key).strip() for key in settings}
catalog, schema, volume = (args[key] for key in ("catalog", "schema", "volume"))
if not all(re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", key) for key in (catalog, schema, volume)):
    raise ValueError("Invalid catalog, schema or volume name")

start, end = (date.fromisoformat(args[key]) for key in ("date_from", "date_to"))
if start >= end:
    raise ValueError("date_to is the exclusive UTC end and must follow date_from")
countries = sorted({item.strip().upper() for item in args["countries"].split(",")})
city_cap = int(args["city_cap"])
if city_cap < 1:
    raise ValueError("city_cap must be positive")
sample_mode = args["sample_mode"].lower() == "true"
if sample_mode and not 28 <= (end - start).days <= 62:
    raise ValueError("Use a 28–62 day window for the early sample")

root = f"/Volumes/{catalog}/{schema}/{volume}"
scope = f"{'sample' if sample_mode else 'full'}_{'_'.join(countries)}_{start}_{end}_cap{city_cap}"
station_records = load_stations(args["metadata_path"] or repo / "data/stations.csv", countries)
station_ids = [item["location_id"] for item in station_records]
spark.conf.set("spark.sql.session.timeZone", "UTC")


def table(name):
    return f"{catalog}.{schema}.{name}"
