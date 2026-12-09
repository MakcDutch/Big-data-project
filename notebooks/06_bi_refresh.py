# Databricks notebook source
# BI semantic layer: (re)creates the read-only `bi_*` views from sql/bi_views.sql.
# Учасник 3 (Максим). Reads only the Silver/Gold contract tables.
from pathlib import Path
import json
import sys

notebook_workspace_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
notebook_path = Path(notebook_workspace_path)
if not str(notebook_path).startswith("/Workspace/"):
    notebook_path = Path("/Workspace") / str(notebook_path).lstrip("/")
repo = notebook_path.parent.parent
if not (repo / "sql/bi_views.sql").is_file():
    raise FileNotFoundError(f"Could not locate sql/bi_views.sql from {notebook_workspace_path}")
sys.path.insert(0, str(repo))

from src.airwatch.analysis import create_bi_views, qualified

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "airwatch")
db = qualified(dbutils.widgets.get("catalog").strip(), dbutils.widgets.get("schema").strip())

required = ["dim_station", "silver_measurements", "silver_quarantine", "dq_audit", "gold_daily_station",
            "gold_predictions", "gold_model_metrics", "gold_anomalies"]
missing = [name for name in required if not spark.catalog.tableExists(f"{db}.{name}")]
if missing:
    raise RuntimeError(f"Upstream tables are missing in {db}: {', '.join(missing)}. Run notebooks 01-05b first.")

# COMMAND ----------
views = create_bi_views(spark, repo, db)
counts = {view: spark.table(view).count() for view in views}
for view, n in counts.items():
    print(f"{view:45s} {n:>10,}")
if counts.get(f"{db}.bi_station", 0) == 0:
    raise RuntimeError("bi_station is empty: no selected stations in dim_station")
dbutils.notebook.exit(json.dumps({"db": db, "views": counts}))
