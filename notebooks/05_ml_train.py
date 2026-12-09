# Databricks notebook source
# Chronological train/validation/test split; no random split across time.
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
dbutils.widgets.text(
    "mlflow_dfs_tmp",
    "/Volumes/workspace/default/airwatch_mlflow_tmp/sparkml",
)
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
mlflow_dfs_tmp = dbutils.widgets.get("mlflow_dfs_tmp").strip()
if not mlflow_dfs_tmp.startswith("/Volumes/"):
    raise ValueError("mlflow_dfs_tmp must point to a writable Unity Catalog Volume path")
dbutils.widgets.text("test_fraction", "0.2")
test_fraction = float(dbutils.widgets.get("test_fraction"))
assert 0 < test_fraction < 0.5

import mlflow
from mlflow.models import infer_signature
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

features = spark.table(f"{catalog}.{schema}.gold_features").dropna(
    subset=["lag_1", "lag_2", "lag_7", "rolling_mean_7d", "target_next_day"]
)
dates = features.select("date").distinct().orderBy("date")
n_dates = dates.count()
if n_dates < 10:
    raise ValueError("Need at least 10 distinct dates for chronological train/valid/test splits")
test_start = dates.orderBy(F.desc("date")).limit(max(1, int(n_dates * test_fraction))).agg(F.min("date")).first()[0]
valid_start = dates.filter(F.col("date") < F.lit(test_start)).orderBy(F.desc("date")).limit(max(1, int(n_dates * test_fraction))).agg(F.min("date")).first()[0]
train = features.filter(F.col("date") < F.lit(valid_start))
valid = features.filter((F.col("date") >= F.lit(valid_start)) & (F.col("date") < F.lit(test_start)))
test = features.filter(F.col("date") >= F.lit(test_start))
if not train.take(1) or not valid.take(1) or not test.take(1):
    raise ValueError("The chronological split produced an empty partition")

inputs = ["lag_1", "lag_2", "lag_7", "rolling_mean_7d", "day_of_week", "month", "heating_season"]
pipeline = Pipeline(stages=[
    VectorAssembler(inputCols=inputs, outputCol="features", handleInvalid="skip"),
    GBTRegressor(featuresCol="features", labelCol="target_next_day", predictionCol="prediction", maxIter=50),
])
with mlflow.start_run() as run:
    mlflow.log_params({"model": "GBTRegressor", "maxIter": 50, "valid_start": str(valid_start), "test_start": str(test_start)})
    model = pipeline.fit(train)
    model_name = f"{catalog}.{schema}.pm25_forecaster"
    signature_input = train.select(*inputs).limit(5)
    signature_output = model.transform(signature_input).select("prediction")
    signature = infer_signature(signature_input, signature_output)
    model_info = mlflow.spark.log_model(
        model,
        artifact_path="model",
        registered_model_name=model_name,
        dfs_tmpdir=mlflow_dfs_tmp,
        signature=signature,
    )
    if model_info.registered_model_version is None:
        raise RuntimeError(f"MLflow did not return a registered version for {model_name}")
    model_version = f"{model_name}:{model_info.registered_model_version}"
    mlflow.set_tag("registered_model_version", model_version)

    metric_rows = []
    test_predictions = None
    for split_name, frame in [("valid", valid), ("test", test)]:
        measured = model.transform(frame).withColumn("y_true", F.col("target_next_day"))
        measured = measured.withColumn("y_pred", F.col("prediction"))
        measured = measured.withColumn("y_pred_baseline", F.col("lag_1"))
        for group_columns, label in [([], "overall"), (["location_id"], "station")]:
            grouped = measured.groupBy(*group_columns) if group_columns else measured
            aggregates = grouped.agg(
                F.avg(F.abs(F.col("y_true") - F.col("y_pred"))).alias("model_mae"),
                F.sqrt(F.avg(F.pow(F.col("y_true") - F.col("y_pred"), 2))).alias("model_rmse"),
                F.avg(F.abs(F.col("y_true") - F.col("y_pred_baseline"))).alias("baseline_mae"),
                F.sqrt(F.avg(F.pow(F.col("y_true") - F.col("y_pred_baseline"), 2))).alias("baseline_rmse"),
            )
            for row in aggregates.collect():
                prefix = "" if label == "overall" else f"station:{row['location_id']}:"
                for metric in ("model_mae", "model_rmse", "baseline_mae", "baseline_rmse"):
                    value = row[metric]
                    metric_rows.append((model_version, split_name, f"{prefix}{metric}", float(value)))
                    if label == "overall":
                        mlflow.log_metric(f"{split_name}_{metric}", float(value))
        if split_name == "test":
            test_predictions = measured

    test_overall = {row[2]: row[3] for row in metric_rows if row[1] == "test" and row[2] in ("model_mae", "baseline_mae")}
    beats_baseline = test_overall["model_mae"] < test_overall["baseline_mae"]
    mlflow.log_metric("test_model_beats_baseline_mae", float(beats_baseline))
    print(
        f"Test MAE: model={test_overall['model_mae']:.4f}, "
        f"baseline={test_overall['baseline_mae']:.4f}; "
        f"model_beats_baseline={beats_baseline}"
    )

    predictions = test_predictions.withColumn("model_version", F.lit(model_version))
    predictions.select("location_id", "date", "y_true", "y_pred", "y_pred_baseline", "model_version").write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.gold_predictions")
    spark.createDataFrame(metric_rows, ["model_version", "split", "metric", "value"]).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.gold_model_metrics")
