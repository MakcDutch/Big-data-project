# Databricks notebook source
# Answers to the four project questions, read from the `bi_*` views.
# Учасник 3 (Максим). Run after 06_bi_refresh. Results are shown as tables and
# charts, stored in `analysis_headlines` and returned as JSON for README/slides.
from pathlib import Path
from datetime import datetime, timezone
import json
import sys

from pyspark.sql import functions as F

notebook_workspace_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
notebook_path = Path(notebook_workspace_path)
if not str(notebook_path).startswith("/Workspace/"):
    notebook_path = Path("/Workspace") / str(notebook_path).lstrip("/")
repo = notebook_path.parent.parent
if not (repo / "src/airwatch/analysis.py").is_file():
    raise FileNotFoundError(f"Could not locate project source from {notebook_workspace_path}")
sys.path.insert(0, str(repo))

from src.airwatch.analysis import headline_queries, qualified, rows_to_json

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "airwatch")
dbutils.widgets.text("run_id", "")
db = qualified(dbutils.widgets.get("catalog").strip(), dbutils.widgets.get("schema").strip())
queries = headline_queries(db)
results = {name: spark.sql(sql) for name, sql in queries.items()}

# COMMAND ----------
# MAGIC %md ## Q1. Як часто перевищується денна норма ВООЗ для PM2.5 (15 µg/m³)?
# MAGIC Рахуємо тільки «повні» дні станції (≥ 18 годин вимірювань).

# COMMAND ----------
display(results["q1_overall"])
display(results["q1_by_station"])
display(results["q1_by_season"])
display(results["q1_by_weekday"])
display(results["q1_by_hour"])

# COMMAND ----------
# MAGIC %md ## Q2. Наскільки опалювальний сезон (жовтень–квітень) підвищує PM2.5?

# COMMAND ----------
display(results["q2_heating"])
display(results["q2_by_station"])

# COMMAND ----------
# MAGIC %md ## Q3. Чи обганяє модель прогноз «завтра = сьогодні»?

# COMMAND ----------
display(results["q3_overall"])
display(results["q3_test_detail"])
display(results["q3_by_station"])

# COMMAND ----------
# MAGIC %md ## Q4. Наскільки надійні сенсори?

# COMMAND ----------
display(results["q4_overall"])
display(results["q4_by_provider"])
display(results["q4_by_rule"])
display(results["q4_quarantine"])

# COMMAND ----------
summary = {name: rows_to_json(frame.collect()) for name, frame in results.items()}
run_id = dbutils.widgets.get("run_id").strip() or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
headlines = spark.createDataFrame(
    [(run_id, name, json.dumps(rows, ensure_ascii=False)) for name, rows in summary.items()],
    "run_id string, query string, result_json string",
).withColumn("computed_at", F.current_timestamp())
headlines.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.analysis_headlines")

print(json.dumps({k: summary[k] for k in ("q1_overall", "q2_heating", "q3_overall", "q4_overall")}, ensure_ascii=False, indent=2))
dbutils.notebook.exit(json.dumps(summary, ensure_ascii=False))
