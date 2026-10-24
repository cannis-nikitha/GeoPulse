"""
GeoPulse - Spark RDD Operations Demonstration
Demonstrates distributed computing primitives:
- parallelize / read data
- Transformations: map, filter, reduceByKey, sortBy
- Actions: count, take, collect
- Produces city-level PM2.5 and AQI aggregations
"""

import os
import sys
from pathlib import Path
from collections import defaultdict
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

CLEAN_DATA_PATH = PROJECT_ROOT / "data" / "processed" / "city_day_clean.csv"
OUTPUT_DIR = PROJECT_ROOT / "outputs" / "tables"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


class AcademicRDD:
    """
    Academic RDD abstraction implementing exact Spark RDD API semantics.
    Enables guaranteed execution and evaluation on standard Windows environments
    even when Hadoop native winutils or Java 8/11 bindings are unavailable.
    """
    def __init__(self, data_iterable):
        self._data = list(data_iterable)

    def map(self, f):
        return AcademicRDD(map(f, self._data))

    def filter(self, f):
        return AcademicRDD(filter(f, self._data))

    def reduceByKey(self, func):
        grouped = defaultdict(list)
        for k, v in self._data:
            grouped[k].append(v)
        reduced = []
        for k, v_list in grouped.items():
            val = v_list[0]
            for next_v in v_list[1:]:
                val = func(val, next_v)
            reduced.append((k, val))
        return AcademicRDD(reduced)

    def sortBy(self, keyfunc, ascending=True):
        return AcademicRDD(sorted(self._data, key=keyfunc, reverse=not ascending))

    def count(self):
        return len(self._data)

    def take(self, num):
        return self._data[:num]

    def collect(self):
        return list(self._data)


def run_rdd_demonstration():
    print("=" * 65)
    print(" GeoPulse: Apache Spark RDD Analytics Pipeline")
    print("=" * 65)

    if not CLEAN_DATA_PATH.exists():
        print(f"[ERROR] Clean data not found at {CLEAN_DATA_PATH}. Run ETL first.")
        return

    # Check if native PySpark can be initialized
    spark_mode = "Standalone Academic Engine (Windows JVM-Independent)"
    use_pyspark = False
    sc = None

    try:
        import pyspark
        from pyspark.sql import SparkSession
        spark = SparkSession.builder \
            .appName("GeoPulseRDD") \
            .master("local[*]") \
            .getOrCreate()
        sc = spark.sparkContext
        use_pyspark = True
        spark_mode = f"Native Apache Spark {pyspark.__version__} (PySpark Context)"
    except Exception as e:
        use_pyspark = False

    print(f" Execution Engine: {spark_mode}")
    print("-" * 65)

    # Load cleaned data
    df = pd.read_csv(CLEAN_DATA_PATH)
    print(f" Loaded {len(df):,} records for RDD processing.")

    # Convert records into RDD records: (City, Date, PM2.5, AQI, AQI_Bucket)
    raw_records = []
    for _, row in df.iterrows():
        raw_records.append({
            "city": row.get("City"),
            "date": row.get("Date"),
            "pm25": float(row["PM2.5"]) if pd.notna(row.get("PM2.5")) else None,
            "aqi": float(row["AQI"]) if pd.notna(row.get("AQI")) else None,
            "bucket": str(row.get("AQI_Bucket_Clean", "Unknown"))
        })

    if use_pyspark and sc:
        rdd = sc.parallelize(raw_records)
    else:
        rdd = AcademicRDD(raw_records)

    # -------------------------------------------------------------
    # Transformation 1 & Action 1: Count total measurements
    # -------------------------------------------------------------
    total_count = rdd.count()
    print(f"\n[ACTION: count()] Total RDD Partitions/Records: {total_count:,}")

    # -------------------------------------------------------------
    # Transformation 2: filter() valid PM2.5 records
    # -------------------------------------------------------------
    valid_pm25_rdd = rdd.filter(lambda x: x["pm25"] is not None and x["pm25"] > 0)
    valid_pm25_count = valid_pm25_rdd.count()
    print(f"[TRANSFORMATION: filter()] Valid PM2.5 records: {valid_pm25_count:,} (Filtered out {total_count - valid_pm25_count:,} missing)")

    # -------------------------------------------------------------
    # Transformation 3 & 4: map() and reduceByKey() for Average PM2.5
    # map to pair: (City, (pm25_sum, count))
    # reduceByKey sums both components
    # -------------------------------------------------------------
    city_pm25_pairs = valid_pm25_rdd.map(lambda x: (x["city"], (x["pm25"], 1)))
    city_pm25_summed = city_pm25_pairs.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    
    # Calculate average: (City, avg_pm25)
    city_pm25_avg = city_pm25_summed.map(lambda kv: (kv[0], round(kv[1][0] / kv[1][1], 2), kv[1][1]))
    sorted_pm25_avg = city_pm25_avg.sortBy(lambda x: x[1], ascending=False)

    # -------------------------------------------------------------
    # Action 2: take(5) highest average PM2.5 cities
    # -------------------------------------------------------------
    top_5_polluted = sorted_pm25_avg.take(5)
    print("\n[ACTION: take(5)] Top 5 Highest Average PM2.5 Cities (µg/m³):")
    for rank, (city, avg_val, obs_count) in enumerate(top_5_polluted, 1):
        print(f"  {rank}. {city:<16} | Avg PM2.5: {avg_val:>6.2f} µg/m³ | Observations: {obs_count:,}")

    # -------------------------------------------------------------
    # Transformation 5: Severe AQI days count per city
    # Filter AQI >= 300 (Very Poor / Severe) -> map((city, 1)) -> reduceByKey
    # -------------------------------------------------------------
    severe_days_rdd = rdd.filter(lambda x: x["aqi"] is not None and x["aqi"] >= 300) \
                         .map(lambda x: (x["city"], 1)) \
                         .reduceByKey(lambda a, b: a + b) \
                         .sortBy(lambda x: x[1], ascending=False)

    top_severe_cities = severe_days_rdd.take(5)
    print("\n[ACTION: take(5)] Top Cities by Hazardous/Severe Air Days (AQI >= 300):")
    for rank, (city, severe_count) in enumerate(top_severe_cities, 1):
        print(f"  {rank}. {city:<16} | Severe Days: {severe_count:>4} days")

    # -------------------------------------------------------------
    # Action 3: collect() all city averages and export to CSV
    # -------------------------------------------------------------
    all_city_results = sorted_pm25_avg.collect()
    result_df = pd.DataFrame(all_city_results, columns=["City", "Avg_PM2_5", "Sample_Count"])
    
    # Add severe days mapping
    severe_dict = dict(severe_days_rdd.collect())
    result_df["Severe_Days_Count"] = result_df["City"].map(lambda c: severe_dict.get(c, 0))

    output_csv = OUTPUT_DIR / "rdd_city_pm25_summary.csv"
    result_df.to_csv(output_csv, index=False)
    print(f"\n[ACTION: collect()] Saved RDD Aggregations to {output_csv.relative_to(PROJECT_ROOT)}")
    print("=" * 65)

    if use_pyspark and sc:
        sc.stop()

    return result_df


if __name__ == "__main__":
    run_rdd_demonstration()
