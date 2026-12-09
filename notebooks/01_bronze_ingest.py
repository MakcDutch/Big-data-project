# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from src.airwatch.archive import S3_ROOT, archive_objects, stage_https

source = f"{root}/daily"
checkpoint = f"{root}/checkpoints/bronze_v1"
mode = args["source_mode"].lower()
if mode not in {"auto", "volume", "s3", "https"}:
    raise ValueError("source_mode must be auto, volume, s3 or https")
files_per_trigger = int(args["files_per_trigger"] or (1 if sample_mode else 64))
if files_per_trigger < 1:
    raise ValueError("files_per_trigger must be positive")
dbutils.fs.mkdirs(source)


def spark_s3_keys(prefix):
    try:
        return [entry.path.split("openaq-data-archive/", 1)[1]
                for entry in dbutils.fs.ls(f"{S3_ROOT}/{prefix}") if not entry.isDir()]
    except Exception as error:
        if any(code in str(error) for code in ("FileNotFoundException", "PATH_NOT_FOUND", "NoSuchKey")):
            return []
        raise


if mode in {"auto", "s3"}:
    try:
        keys = archive_objects(station_ids, start, end, spark_s3_keys)
        if not keys:
            raise RuntimeError("No native S3 objects for this scope")
        present = {entry.name for entry in dbutils.fs.ls(source)}

        def copy_native(key):
            name = key.rsplit("/", 1)[-1]
            if name not in present and not dbutils.fs.cp(f"{S3_ROOT}/{key}", f"{source}/{name}"):
                raise RuntimeError(f"Could not stage {name}")

        with ThreadPoolExecutor(max_workers=12) as pool:
            for _ in pool.map(copy_native, keys):
                pass
        mode = "s3"
    except Exception as error:
        if mode == "s3":
            raise
        print(f"Native S3 unavailable ({type(error).__name__}); trying public HTTPS.")
        mode = "https"

if mode == "https":
    stage_https(station_ids, start, end, Path(source))
if not any(entry.name.endswith(".csv.gz") for entry in dbutils.fs.ls(source)):
    raise RuntimeError(f"Stage the archive in {source} before running Bronze")

# All source columns as strings. The rescued column records historical header drift.
raw_schema = "location_id STRING, sensors_id STRING, location STRING, datetime STRING, lat STRING, lon STRING, parameter STRING, units STRING, value STRING, _rescued_data STRING"
raw = (spark.readStream.format("cloudFiles")
       .option("cloudFiles.format", "csv")
       .option("cloudFiles.schemaEvolutionMode", "rescue")
       .option("cloudFiles.maxFilesPerTrigger", files_per_trigger)
       .option("cloudFiles.useStrictGlobber", "true")
       .option("rescuedDataColumn", "_rescued_data")
       .option("pathGlobFilter", "*.csv.gz")
       .option("header", "true")
       .schema(raw_schema).load(source)
       .select("*", F.col("_metadata.file_path").alias("_source_file"),
               F.current_timestamp().alias("_ingested_at")))

query = (raw.writeStream.format("delta").option("checkpointLocation", checkpoint)
         .outputMode("append").trigger(availableNow=True).toTable(table("bronze_measurements")))
query.awaitTermination()
dbutils.notebook.exit(json.dumps({"source_mode": mode, "bronze_measurements": spark.table(table("bronze_measurements")).count()}))
