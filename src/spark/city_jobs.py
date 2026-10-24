"""
GeoPulse smart-city Spark jobs (run inside the Spark container).

    spark-submit src/spark/city_jobs.py --job export_incidents
    spark-submit src/spark/city_jobs.py --job incident_aggregation --partitions 16
    spark-submit src/spark/city_jobs.py --job hotspots --cell-m 500 --salt 8
    spark-submit src/spark/city_jobs.py --job pollution_analysis
    spark-submit src/spark/city_jobs.py --job historical_stats
    # on the standalone cluster (docker compose --profile cluster up -d):
    spark-submit --master spark://spark-master:7077 src/spark/city_jobs.py --job hotspots

Data flow
  export_incidents     PostGIS --JDBC (partitioned by year)--> s3a://<bucket>/curated/incidents_enriched/
  incident_aggregation curated incidents -> counts by NTA x month x severity
  hotspots             curated incidents -> ~cell_m grid counts (equirectangular metres at 40.7 N),
                       optional key salting to spread skewed hot cells across tasks
  pollution_analysis   s3a clean/aq_hourly -> daily station means, exceedance days (EPA 35 / WHO 15 µg/m³)
  historical_stats     incidents x weather x congestion x PM2.5 joined by borough and ISO week

Every run is recorded in the PostGIS table spark_jobs (status, master, workers, partitions,
rows in/out, duration, config, error). Empty inputs finish with status EMPTY_INPUT.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config

BUCKET = config.S3_BUCKET
LAT0 = 40.7                              # reference latitude for the equirectangular grid
M_PER_DEG_LAT = 111_320.0
M_PER_DEG_LON = 111_320.0 * math.cos(math.radians(LAT0))


def lake(path: str, source: str) -> str:
    return f"s3a://{BUCKET}/{path}" if source == "s3" else str(config.LAKE_DIR / path)


def spark_session(name: str, partitions: int):
    from pyspark.sql import SparkSession

    b = (SparkSession.builder.appName(f"GeoPulse-{name}")
         .config("spark.sql.shuffle.partitions", str(partitions))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", config.S3_ENDPOINT))
         .config("spark.hadoop.fs.s3a.access.key", os.environ.get("S3_ACCESS_KEY", config.S3_ACCESS_KEY))
         .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("S3_SECRET_KEY", config.S3_SECRET_KEY))
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def jdbc_url() -> str:
    return f"jdbc:postgresql://{os.environ.get('POSTGRES_HOST', config.POSTGRES_HOST)}:{config.POSTGRES_PORT}/{config.POSTGRES_DB}"


def jdbc_props() -> dict:
    return {"user": config.POSTGRES_USER, "password": config.POSTGRES_PASSWORD, "driver": "org.postgresql.Driver"}


# ------------------------------------------------------------------ job metadata

class JobRecord:
    def __init__(self, job_name: str, args):
        self.job_id = f"{job_name}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:4]}"
        self.row = {"job_id": self.job_id, "job_name": job_name, "status": "RUNNING", "config": vars(args),
                    "started_at": datetime.now(timezone.utc)}
        self.t0 = time.time()
        self._write()

    def _write(self):
        try:
            import psycopg
            from psycopg.types.json import Jsonb

            dsn = config.postgres_dsn(host=os.environ.get("POSTGRES_HOST", config.POSTGRES_HOST))
            with psycopg.connect(dsn, autocommit=True) as conn:
                r = self.row
                conn.execute("""
                    INSERT INTO spark_jobs (job_id, job_name, status, master, workers, cores, partitions, input_uri,
                        output_uri, input_rows, output_rows, config, error, started_at, completed_at, duration_s)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (job_id) DO UPDATE SET status=EXCLUDED.status, master=EXCLUDED.master,
                        workers=EXCLUDED.workers, cores=EXCLUDED.cores, partitions=EXCLUDED.partitions,
                        input_uri=EXCLUDED.input_uri, output_uri=EXCLUDED.output_uri, input_rows=EXCLUDED.input_rows,
                        output_rows=EXCLUDED.output_rows, error=EXCLUDED.error, completed_at=EXCLUDED.completed_at,
                        duration_s=EXCLUDED.duration_s""",
                             (r["job_id"], r["job_name"], r["status"], r.get("master"), r.get("workers"),
                              r.get("cores"), r.get("partitions"), r.get("input_uri"), r.get("output_uri"),
                              r.get("input_rows"), r.get("output_rows"), Jsonb(r["config"]), r.get("error"),
                              r["started_at"], r.get("completed_at"), r.get("duration_s")))
        except Exception as exc:  # metadata store unavailable: still print and keep a local record
            print(f"[warn] spark_jobs not updated in PostGIS: {exc}")
        out = config.OUTPUTS_DIR / "jobs"
        out.mkdir(parents=True, exist_ok=True)
        (out / f"spark_{self.job_id}.json").write_text(json.dumps(self.row, default=str, indent=1), encoding="utf-8")

    def update(self, **kw):
        self.row.update(kw)
        self._write()

    def finish(self, status: str, **kw):
        self.row.update(kw, status=status, completed_at=datetime.now(timezone.utc),
                        duration_s=round(time.time() - self.t0, 2))
        self._write()


def cluster_info(spark) -> dict:
    sc = spark.sparkContext
    executors = sc._jsc.sc().getExecutorMemoryStatus().size()   # includes the driver
    return {"master": sc.master, "workers": max(1, executors - 1) if not sc.master.startswith("local") else 1,
            "cores": sc.defaultParallelism}


# ------------------------------------------------------------------ jobs

def export_incidents(spark, a, rec):
    """PostGIS -> lake: enriched incidents (NTA, borough, lat/lon) read in parallel by year via JDBC."""
    query = """(SELECT incident_id, occurred_at, occurred_at_local, extract(year FROM occurred_at_local)::int AS year,
                       borough, nta_id, severity, involves, persons_injured, persons_killed,
                       ST_Y(geom) AS lat, ST_X(geom) AS lon, data_origin FROM incidents) q"""
    df = spark.read.jdbc(jdbc_url(), query, column="year", lowerBound=2019, upperBound=2024,
                         numPartitions=a.partitions, properties=jdbc_props())
    out = lake("curated/incidents_enriched", a.source)
    n = df.count()
    rec.update(input_uri="postgis:incidents", output_uri=out, input_rows=n)
    if n == 0:
        return "EMPTY_INPUT", 0, out
    df.repartition("year").write.mode("overwrite").partitionBy("year").parquet(out)
    return "SUCCESS", n, out


def _incidents(spark, a):
    from pyspark.sql import functions as F

    df = spark.read.parquet(lake("curated/incidents_enriched", a.source))
    if a.replicate > 1:   # documented replication for scaling experiments (real rows repeated)
        df = df.crossJoin(spark.range(a.replicate).withColumnRenamed("id", "replica_id"))
    return df.repartition(a.partitions).withColumn("month", F.date_trunc("month", "occurred_at_local"))


def incident_aggregation(spark, a, rec):
    from pyspark.sql import functions as F

    df = _incidents(spark, a)
    n = df.count()
    rec.update(input_uri=lake("curated/incidents_enriched", a.source), input_rows=n)
    if n == 0:
        return "EMPTY_INPUT", 0, None
    out_df = (df.where(F.col("nta_id").isNotNull())
              .groupBy("borough", "nta_id", "month")
              .agg(F.count("*").alias("incidents"),
                   F.sum(F.when(F.col("severity") == "injury", 1).otherwise(0)).alias("injury"),
                   F.sum(F.when(F.col("severity") == "fatal", 1).otherwise(0)).alias("fatal"),
                   F.sum("persons_injured").alias("persons_injured")))
    out = lake(f"curated/incident_aggregation/run={rec.job_id}", a.source)
    out_df.write.mode("overwrite").parquet(out)
    return "SUCCESS", out_df.count(), out


def hotspots(spark, a, rec):
    from pyspark.sql import functions as F

    df = _incidents(spark, a)
    n = df.count()
    rec.update(input_uri=lake("curated/incidents_enriched", a.source), input_rows=n)
    if n == 0:
        return "EMPTY_INPUT", 0, None
    cells = (df.withColumn("gx", F.floor(F.col("lon") * F.lit(M_PER_DEG_LON) / a.cell_m).cast("long"))
               .withColumn("gy", F.floor(F.col("lat") * F.lit(M_PER_DEG_LAT) / a.cell_m).cast("long")))
    if a.salt > 1:
        # Skew handling: a few downtown cells hold many rows. Salting splits each hot key over
        # `salt` sub-keys for the first aggregation, then a second, small aggregation merges them.
        partial = (cells.withColumn("salt", (F.rand(seed=7) * a.salt).cast("int"))
                   .groupBy("gx", "gy", "salt").agg(F.count("*").alias("n"),
                                                     F.sum(F.when(F.col("severity") != "property_damage", 1)
                                                           .otherwise(0)).alias("n_casualty")))
        agg = partial.groupBy("gx", "gy").agg(F.sum("n").alias("incidents"), F.sum("n_casualty").alias("n_casualty"))
    else:
        agg = cells.groupBy("gx", "gy").agg(F.count("*").alias("incidents"),
                                            F.sum(F.when(F.col("severity") != "property_damage", 1).otherwise(0))
                                            .alias("n_casualty"))
    stats = agg.agg(F.mean("incidents").alias("mu"), F.stddev("incidents").alias("sd")).first()
    out_df = (agg.withColumn("z_score", (F.col("incidents") - F.lit(stats["mu"])) / F.lit(stats["sd"] or 1.0))
              .withColumn("lat", (F.col("gy") + 0.5) * a.cell_m / F.lit(M_PER_DEG_LAT))
              .withColumn("lon", (F.col("gx") + 0.5) * a.cell_m / F.lit(M_PER_DEG_LON))
              .orderBy(F.desc("incidents")))
    out = lake(f"curated/hotspots/run={rec.job_id}", a.source)
    out_df.write.mode("overwrite").parquet(out)
    return "SUCCESS", out_df.count(), out


def pollution_analysis(spark, a, rec):
    from pyspark.sql import functions as F

    src = lake("clean/aq_hourly", a.source)
    df = spark.read.parquet(src).repartition(a.partitions)
    n = df.count()
    rec.update(input_uri=src, input_rows=n)
    if n == 0:
        return "EMPTY_INPUT", 0, None
    keys = ["station_id"] + (["site_name"] if "site_name" in df.columns else [])   # EPA hourly files carry no site name
    daily = (df.withColumn("day", F.to_date("observed_at_local"))
             .groupBy(*keys, "parameter", "day")
             .agg(F.avg("value").alias("daily_mean"), F.count("*").alias("hours")))
    daily = daily.where(F.col("hours") >= 18)            # EPA 75 % completeness rule for a valid day
    pm = daily.where(F.col("parameter") == "pm25")
    out_df = (pm.groupBy(*keys)
              .agg(F.count("*").alias("valid_days"), F.round(F.avg("daily_mean"), 2).alias("mean_pm25"),
                   F.sum(F.when(F.col("daily_mean") > 35, 1).otherwise(0)).alias("days_above_epa_35"),
                   F.sum(F.when(F.col("daily_mean") > 15, 1).otherwise(0)).alias("days_above_who_15"),
                   F.round(F.max("daily_mean"), 1).alias("max_daily_mean")))
    out = lake(f"curated/pollution_analysis/run={rec.job_id}", a.source)
    out_df.write.mode("overwrite").parquet(out)
    return "SUCCESS", out_df.count(), out


def historical_stats(spark, a, rec):
    """Borough x ISO-week panel joining four sources (input for trends and correlation)."""
    from pyspark.sql import functions as F

    inc = _incidents(spark, a).where(F.col("borough").isNotNull())
    n = inc.count()
    rec.update(input_uri="curated/incidents_enriched + clean/weather_hourly + clean/congestion_borough_hourly + "
                         "clean/aq_hourly", input_rows=n)
    if n == 0:
        return "EMPTY_INPUT", 0, None
    wk = lambda c: F.date_trunc("week", c)  # noqa: E731  (ISO weeks start on Monday)
    i = inc.groupBy("borough", wk("occurred_at_local").alias("week")).agg(
        F.count("*").alias("incidents"),
        F.sum(F.when(F.col("severity") != "property_damage", 1).otherwise(0)).alias("casualty_incidents"))
    w = (spark.read.parquet(lake("clean/weather_hourly", a.source))
         .groupBy(F.col("place").alias("borough"), wk("observed_at_local").alias("week"))
         .agg(F.round(F.sum("precipitation_mm"), 1).alias("precip_mm"), F.round(F.avg("temperature_c"), 1).alias("temp_c"),
              F.count("*").alias("weather_hours")))
    panel = i.join(w, ["borough", "week"], "left")
    for name, path, agg in (
            ("congestion", "clean/congestion_borough_hourly",
             [F.round(F.avg("avg_speed_kmh"), 2).alias("speed_kmh"), F.count("*").alias("speed_hours")]),):
        try:
            c = (spark.read.parquet(lake(path, a.source))
                 .groupBy("borough", wk("hour_local").alias("week")).agg(*agg))
            panel = panel.join(c, ["borough", "week"], "left")
        except Exception as exc:   # source not yet ingested: column stays missing, recorded in config
            rec.row["config"][f"{name}_unavailable"] = str(exc)[:200]
    try:
        aq = spark.read.parquet(lake("clean/aq_hourly", a.source)).where(F.col("parameter") == "pm25")
        st = spark.read.jdbc(jdbc_url(), "(SELECT station_id, borough FROM aq_stations) s", properties=jdbc_props())
        pm = (aq.join(st, "station_id").groupBy("borough", wk("observed_at_local").alias("week"))
              .agg(F.round(F.avg("value"), 2).alias("pm25"), F.count("*").alias("pm25_hours")))
        panel = panel.join(pm, ["borough", "week"], "left")
    except Exception as exc:
        rec.row["config"]["pm25_unavailable"] = str(exc)[:200]
    out = lake(f"curated/historical_stats/run={rec.job_id}", a.source)
    panel.write.mode("overwrite").parquet(out)
    return "SUCCESS", panel.count(), out


JOBS = {"export_incidents": export_incidents, "incident_aggregation": incident_aggregation, "hotspots": hotspots,
        "pollution_analysis": pollution_analysis, "historical_stats": historical_stats}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="GeoPulse smart-city Spark jobs")
    ap.add_argument("--job", required=True, choices=list(JOBS))
    ap.add_argument("--partitions", type=int, default=8)
    ap.add_argument("--source", choices=["s3", "local"], default="s3")
    ap.add_argument("--cell-m", type=int, default=500)
    ap.add_argument("--salt", type=int, default=1, help="salting factor for skewed keys (1 = off)")
    ap.add_argument("--replicate", type=int, default=1, help="repeat real rows N times (scaling experiments only)")
    a = ap.parse_args(argv)
    rec = JobRecord(a.job, a)
    spark = None
    try:
        spark = spark_session(a.job, a.partitions)
        rec.update(**cluster_info(spark), partitions=a.partitions)
        status, out_rows, out = JOBS[a.job](spark, a, rec)
        rec.finish(status, output_rows=out_rows, output_uri=out)
        print(json.dumps({k: rec.row.get(k) for k in ("job_id", "status", "master", "workers", "input_rows",
                                                      "output_rows", "output_uri", "duration_s")}, default=str))
        return 0
    except Exception as exc:
        rec.finish("FAILED", error=f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1500:]}")
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
