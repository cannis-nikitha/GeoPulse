"""
Spark side of the GeoPulse benchmark (runs inside the spark container via spark-submit).

    spark-submit --master local[4] src/benchmark/spark_bench.py --run-id R --mode "local[4]" \
        --sizes 0.25,1 --replicate 1,4 --partitions 8,32 --repeats 3

Input: real enriched incidents (s3a curated/incidents_enriched) and hourly weather
(s3a clean/weather_hourly). Each dataset size is materialised and cached first, so the
timings measure computation only. Actions use the `noop` sink, which forces full execution
without writing output. Results are written to outputs/benchmarks/<run_id>__<mode>.json.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.benchmark.tasks import TASKS, spark_task
from src.spark.city_jobs import cluster_info, lake, spark_session


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--mode", required=True, help="label, e.g. local[1], local[8], standalone-2w")
    ap.add_argument("--sizes", default="0.25,1.0", help="fractions of the real rows")
    ap.add_argument("--replicate", default="1", help="replication factors applied to the full real dataset")
    ap.add_argument("--partitions", default="8")
    ap.add_argument("--repeats", type=int, default=3)
    a = ap.parse_args(argv)

    from pyspark.sql import functions as F

    spark = spark_session("benchmark", 8)
    sc = spark.sparkContext
    if not sc.master.startswith("local"):
        # executors register asynchronously: wait until every worker has joined before measuring,
        # otherwise the run would be labelled (and partly executed) with fewer workers than intended
        expected = int(os.environ.get("BENCH_EXPECTED_WORKERS", "2"))
        deadline = time.time() + 90
        while sc._jsc.sc().getExecutorMemoryStatus().size() - 1 < expected and time.time() < deadline:
            time.sleep(1)
    info = cluster_info(spark)
    base = (spark.read.parquet(lake("curated/incidents_enriched", "s3"))
            .select("incident_id", "nta_id", "borough", "severity", "lat", "lon", "occurred_at_local")
            .withColumn("month", F.date_trunc("month", "occurred_at_local"))
            .withColumn("day", F.to_date("occurred_at_local")).drop("occurred_at_local"))
    weather = (spark.read.parquet(lake("clean/weather_hourly", "s3"))
               .groupBy(F.col("place").alias("borough"), F.to_date("observed_at_local").alias("day"))
               .agg(F.sum("precipitation_mm").alias("precip_mm"))).cache()
    weather.count()
    real_rows = base.count()

    sizes = [(float(f), 1) for f in a.sizes.split(",")] + \
            [(1.0, int(r)) for r in a.replicate.split(",") if int(r) > 1]
    results = []
    for frac, rep in sizes:
        df = base if frac >= 1.0 else base.where((F.abs(F.hash("incident_id")) % 10000) < int(frac * 10000))
        if rep > 1:
            df = df.crossJoin(spark.range(rep).withColumnRenamed("id", "replica_id"))
        for p in [int(x) for x in a.partitions.split(",")]:
            dfp = df.repartition(p).cache()
            n = dfp.count()                                   # materialise: excluded from timings
            for task in TASKS:
                for i in range(a.repeats):
                    t0 = time.perf_counter()
                    out = spark_task(task, dfp, weather)
                    out.write.format("noop").mode("overwrite").save()
                    secs = time.perf_counter() - t0
                    results.append({"task": task, "engine": "spark", "mode": a.mode, "workers": info["workers"],
                                    "cores": info["cores"], "partitions": p, "dataset_rows": n, "fraction": frac,
                                    "replication": rep, "repeat_index": i, "seconds": round(secs, 4),
                                    "rows_per_s": round(n / secs, 1)})
                    print(f"{a.mode:<14} {task:<15} rows={n:>9,} p={p:<4} rep#{i} {secs:7.3f}s", flush=True)
            dfp.unpersist()

    end_info = cluster_info(spark)
    if end_info != info:
        print(f"[warn] cluster changed during run: start {info} end {end_info}", flush=True)
    env = {"spark_version": spark.version, "master": info["master"], "workers": info["workers"],
           "cores": info["cores"], "cluster_at_end": end_info, "container_cpus": os.cpu_count(), "python": platform.python_version(),
           "real_rows": real_rows, "physical_machine": "single host (Docker Desktop / WSL2)"}
    out_dir = config.BENCHMARKS_DIR
    out_dir.mkdir(parents=True, exist_ok=True)
    safe = a.mode.replace("[", "").replace("]", "").replace("/", "_").replace(":", "")
    (out_dir / f"{a.run_id}__{safe}.json").write_text(json.dumps({"environment": env, "results": results}, indent=1),
                                                     encoding="utf-8")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
