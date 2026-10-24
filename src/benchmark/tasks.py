"""
Benchmark task definitions - the same three analytical tasks implemented for pandas
(single process) and Spark, so timings compare like with like.

  aggregation     incidents grouped by NTA x month x severity, counted
  hotspot_grid    incidents binned into ~500 m equirectangular grid cells, counted
  area_time_join  incidents per borough-day joined to daily borough weather, then
                  aggregated into rainy-day vs dry-day incident means (a shuffle join)
"""

from __future__ import annotations

import math

CELL_M = 500
M_LAT = 111_320.0
M_LON = 111_320.0 * math.cos(math.radians(40.7))
TASKS = ("aggregation", "hotspot_grid", "area_time_join")


# ------------------------------------------------------------------ pandas

def pandas_task(task: str, inc, weather_daily):
    import numpy as np

    if task == "aggregation":
        return inc.groupby(["nta_id", "month", "severity"], observed=True).size()
    if task == "hotspot_grid":
        gx = np.floor(inc["lon"].to_numpy() * M_LON / CELL_M).astype("int64")
        gy = np.floor(inc["lat"].to_numpy() * M_LAT / CELL_M).astype("int64")
        key = gx * 1_000_000 + gy
        vals, counts = np.unique(key, return_counts=True)
        return counts
    if task == "area_time_join":
        daily = inc.groupby(["borough", "day"], observed=True).size().rename("incidents").reset_index()
        j = daily.merge(weather_daily, on=["borough", "day"], how="inner")
        return j.groupby(j["precip_mm"] >= 1.0)["incidents"].mean()
    raise ValueError(task)


# ------------------------------------------------------------------ spark

def spark_task(task: str, inc, weather_daily):
    from pyspark.sql import functions as F

    if task == "aggregation":
        return inc.groupBy("nta_id", "month", "severity").count()
    if task == "hotspot_grid":
        return (inc.withColumn("gx", F.floor(F.col("lon") * F.lit(M_LON) / CELL_M))
                   .withColumn("gy", F.floor(F.col("lat") * F.lit(M_LAT) / CELL_M))
                   .groupBy("gx", "gy").count())
    if task == "area_time_join":
        daily = inc.groupBy("borough", "day").agg(F.count("*").alias("incidents"))
        j = daily.join(weather_daily, ["borough", "day"], "inner")
        return j.groupBy((F.col("precip_mm") >= 1.0).alias("rainy")).agg(F.avg("incidents"))
    raise ValueError(task)
