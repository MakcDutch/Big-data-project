"""Compare physical layouts using the same Silver rows and Spark queries."""

import io
from contextlib import redirect_stdout
from statistics import median
from time import perf_counter
from uuid import uuid4

from pyspark.sql import functions as F


def benchmark(spark, dbutils, silver, root, table, run_id, location_id):
    source = silver.withColumn("month", F.date_format("ts_utc", "yyyy-MM"))
    period = source.agg(F.max("month").alias("last_month"), F.countDistinct("month").alias("months")).first()
    last_month = period.last_month
    shard = F.pmod(F.xxhash64("location_id", "sensor_id", "ts_utc"), F.lit(2))
    batches = [source.filter(shard == index).repartition("month") for index in range(2)]
    identifier = uuid4().hex[:12]
    path = f"{root}/benchmarks/{identifier}"
    delta = table(f"_p1_bench_delta_{identifier}")
    frames = {}
    size = {}

    def bytes_under(location):
        return sum(bytes_under(entry.path) if entry.isDir() else entry.size for entry in dbutils.fs.ls(location))

    try:
        for label, fmt, options in (("CSV.gz", "csv", {"compression": "gzip", "header": "true"}),
                                    ("Parquet", "parquet", {"compression": "snappy"})):
            location = f"{path}/{fmt}"
            for batch in batches:
                (batch.write.format(fmt).mode("append").options(**options)
                 .partitionBy("month").save(location))
            frames[label] = lambda fmt=fmt, location=location, options=options: (
                spark.read.format(fmt).options(**options).schema(source.schema).load(location))
            size[label] = bytes_under(location)
        source.limit(0).write.format("delta").partitionBy("month").saveAsTable(delta)
        spark.sql(f"""ALTER TABLE {delta} SET TBLPROPERTIES (
            'delta.autoOptimize.autoCompact' = 'false', 'delta.autoOptimize.optimizeWrite' = 'false')""")
        for batch in batches:
            batch.write.format("delta").mode("append").saveAsTable(delta)
        frames["Delta"] = lambda: spark.table(delta)
        size["Delta"] = spark.sql(f"DESCRIBE DETAIL {delta}").first()["sizeInBytes"]

        def query(frame, workload):
            if workload == "month_and_station":
                frame = frame.filter((F.col("month") == last_month) & (F.col("location_id") == location_id))
            return frame.agg(F.count("*").alias("rows"), F.sum("value").alias("value_sum"))

        references = {name: query(source, name).first() for name in ("full_scan", "month_and_station")}

        def measure(label, load):
            result = {"format": label, "bytes": size[label]}
            for workload, reference in references.items():
                plan_log = io.StringIO()
                with redirect_stdout(plan_log):
                    query(load(), workload).explain(mode="formatted")
                plan = plan_log.getvalue()
                filters = [line.strip() for line in plan.splitlines() if "partitionfilters:" in line.lower()]
                durations = []
                for attempt in range(4):
                    start = perf_counter()
                    actual = query(load(), workload).first()
                    elapsed = perf_counter() - start
                    if actual.rows != reference.rows or abs((actual.value_sum or 0) - (reference.value_sum or 0)) > 1e-7 * max(1, abs(reference.value_sum or 0)):
                        raise RuntimeError(f"Benchmark result mismatch for {label}/{workload}")
                    if attempt:
                        durations.append(elapsed)
                result[workload] = {"median_s": round(median(durations), 3), "rows": actual.rows,
                                    "partition_filters": filters}
            return result

        results = [measure(label, load) for label, load in frames.items()]
        optimize = spark.sql(f"OPTIMIZE {delta} ZORDER BY (location_id)").first().metrics
        size["Delta + Z-ORDER"] = spark.sql(f"DESCRIBE DETAIL {delta}").first()["sizeInBytes"]
        results.append(measure("Delta + Z-ORDER", frames["Delta"]))
        return {"run_id": run_id, "month": last_month, "months": period.months, "location_id": location_id,
                "results": results, "optimize": {"files_added": optimize.numFilesAdded,
                                                 "files_removed": optimize.numFilesRemoved}}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {delta}")
        dbutils.fs.rm(path, recurse=True)
