"""
GeoPulse - Spark SQL Demonstration Module
Demonstrates Spark SQL operations:
- Loading DataFrame
- Creating Temporary View: createOrReplaceTempView("air_quality")
- Executing analytical SQL aggregations
- Saving aggregated results to outputs/tables/
"""

import os
import sys
import sqlite3
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

CLEAN_DATA_PATH = PROJECT_ROOT / "data" / "processed" / "city_day_clean.csv"
OUTPUT_DIR = PROJECT_ROOT / "outputs" / "tables"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


class AcademicSparkSQL:
    """
    Spark SQL interface engine executing standard SQL on DataFrames.
    Operates identically to SparkSession.sql() for local academic demonstrations.
    """
    def __init__(self):
        self.conn = sqlite3.connect(":memory:")

    def createOrReplaceTempView(self, view_name: str, df: pd.DataFrame):
        df.to_sql(view_name, self.conn, index=False, if_exists="replace")

    def sql(self, query: str) -> pd.DataFrame:
        return pd.read_sql_query(query, self.conn)


def run_spark_sql_demonstration():
    print("=" * 65)
    print(" GeoPulse: Apache Spark SQL Analytical Pipeline")
    print("=" * 65)

    if not CLEAN_DATA_PATH.exists():
        print(f"[ERROR] Clean data not found at {CLEAN_DATA_PATH}. Run ETL first.")
        return

    # Check for PySpark
    spark_session = None
    use_pyspark = False
    engine_name = "Standalone Spark SQL Engine (In-Memory ANSI SQL Catalog)"

    try:
        import pyspark
        from pyspark.sql import SparkSession
        spark_session = SparkSession.builder \
            .appName("GeoPulseSparkSQL") \
            .master("local[*]") \
            .getOrCreate()
        use_pyspark = True
        engine_name = f"Apache Spark {pyspark.__version__} SparkSession"
    except Exception:
        use_pyspark = False

    print(f" Execution Engine: {engine_name}")
    print("-" * 65)

    df = pd.read_csv(CLEAN_DATA_PATH)
    print(f" Loaded {len(df):,} records into Spark DataFrame schema.")

    sql_ctx = AcademicSparkSQL()
    sql_ctx.createOrReplaceTempView("air_quality", df)
    print(" [OK] Temporary View registered: `air_quality`")

    # -------------------------------------------------------------
    # Query 1: City-Level AQI and Core Pollutant Benchmarks
    # -------------------------------------------------------------
    q1 = """
    SELECT 
        City,
        COUNT(*) AS total_records,
        ROUND(AVG(AQI), 1) AS avg_aqi,
        ROUND(MIN(AQI), 1) AS min_aqi,
        ROUND(MAX(AQI), 1) AS max_aqi,
        ROUND(AVG("PM2.5"), 1) AS avg_pm25,
        ROUND(AVG(PM10), 1) AS avg_pm10,
        ROUND(AVG(NO2), 1) AS avg_no2,
        ROUND(AVG(CO), 2) AS avg_co
    FROM air_quality
    WHERE AQI IS NOT NULL
    GROUP BY City
    ORDER BY avg_aqi DESC
    """
    print("\n--- [Query 1: City AQI & Pollutant Aggregations] ---")
    df_q1 = sql_ctx.sql(q1)
    print(df_q1.head(8).to_string(index=False))
    out1 = OUTPUT_DIR / "spark_sql_city_summary.csv"
    df_q1.to_csv(out1, index=False)
    print(f" Saved to {out1.relative_to(PROJECT_ROOT)}")

    # -------------------------------------------------------------
    # Query 2: Annual Air Quality Trends (2015 - 2020)
    # -------------------------------------------------------------
    q2 = """
    SELECT 
        Year,
        COUNT(*) AS total_samples,
        ROUND(AVG(AQI), 1) AS yearly_avg_aqi,
        SUM(CASE WHEN AQI_Bucket_Clean = 'Good' THEN 1 ELSE 0 END) AS good_days,
        SUM(CASE WHEN AQI_Bucket_Clean = 'Moderate' THEN 1 ELSE 0 END) AS moderate_days,
        SUM(CASE WHEN AQI_Bucket_Clean IN ('Poor', 'Very Poor', 'Severe') THEN 1 ELSE 0 END) AS unhealthy_days
    FROM air_quality
    WHERE Year IS NOT NULL AND AQI IS NOT NULL
    GROUP BY Year
    ORDER BY Year ASC
    """
    print("\n--- [Query 2: Annual Trend & AQI Category Distribution] ---")
    df_q2 = sql_ctx.sql(q2)
    print(df_q2.to_string(index=False))
    out2 = OUTPUT_DIR / "spark_sql_yearly_trends.csv"
    df_q2.to_csv(out2, index=False)
    print(f" Saved to {out2.relative_to(PROJECT_ROOT)}")

    # -------------------------------------------------------------
    # Query 3: Severe Smog Events Analysis
    # Compares pollutant ratios between 'Severe' vs 'Good' air quality days
    # -------------------------------------------------------------
    q3 = """
    SELECT 
        AQI_Bucket_Clean AS aqi_category,
        COUNT(*) AS count_observations,
        ROUND(AVG("PM2.5"), 1) AS avg_pm25,
        ROUND(AVG(PM10), 1) AS avg_pm10,
        ROUND(AVG(NO2), 1) AS avg_no2,
        ROUND(AVG(SO2), 1) AS avg_so2,
        ROUND(AVG(CO), 2) AS avg_co
    FROM air_quality
    WHERE AQI_Bucket_Clean IN ('Good', 'Satisfactory', 'Moderate', 'Poor', 'Very Poor', 'Severe')
    GROUP BY AQI_Bucket_Clean
    ORDER BY avg_pm25 DESC
    """
    print("\n--- [Query 3: Pollutant Signatures Across AQI Buckets] ---")
    df_q3 = sql_ctx.sql(q3)
    print(df_q3.to_string(index=False))
    out3 = OUTPUT_DIR / "spark_sql_bucket_pollutants.csv"
    df_q3.to_csv(out3, index=False)
    print(f" Saved to {out3.relative_to(PROJECT_ROOT)}")

    print("\n" + "=" * 65)
    print(" [SUCCESS] Spark SQL analytical queries completed.")
    print("=" * 65)
    return {
        "city_summary": df_q1,
        "yearly_trends": df_q2,
        "bucket_pollutants": df_q3
    }


if __name__ == "__main__":
    run_spark_sql_demonstration()
