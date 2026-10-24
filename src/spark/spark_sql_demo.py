"""
GeoPulse - Spark SQL demonstration (real SparkSession, no emulation).

Sources: data/processed/city_day.parquet            (29,531 rows)
         data/processed/station_hour/year=*/*.parquet (2,589,083 rows, partitioned)
Run:     docker compose exec spark spark-submit src/spark/spark_sql_demo.py
         (or .\\scripts\\run_spark_jobs.ps1 sql)

Shows schema inspection, temporary views and SQL for city summaries,
monthly time series, pollutant statistics and an hourly profile computed over
the full 2.6 M-row station_hour dataset. Results are persisted under
outputs/tables/ (CSV for the dashboard, Parquet written by Spark).
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.spark.common import RunReport, get_spark

QUERIES = {
    "city_summary": """
        SELECT City,
               COUNT(*)                                   AS days,
               COUNT(AQI)                                 AS aqi_days,
               ROUND(AVG(AQI), 1)                         AS avg_aqi,
               MIN(AQI)                                   AS min_aqi,
               MAX(AQI)                                   AS max_aqi,
               ROUND(AVG(`PM2.5`), 1)                     AS avg_pm25,
               ROUND(AVG(PM10), 1)                        AS avg_pm10,
               ROUND(AVG(NO2), 1)                         AS avg_no2,
               ROUND(AVG(CO), 2)                          AS avg_co,
               ROUND(AVG(CASE WHEN AQI > 200 THEN 1.0 WHEN AQI IS NOT NULL THEN 0.0 END), 3)
                                                          AS share_poor_or_worse
        FROM city_day
        GROUP BY City
        ORDER BY avg_aqi DESC NULLS LAST
    """,
    "monthly_city": """
        SELECT City,
               CAST(date_trunc('MONTH', Date) AS DATE)    AS month,
               COUNT(AQI)                                 AS aqi_days,
               ROUND(AVG(AQI), 1)                         AS avg_aqi,
               ROUND(AVG(`PM2.5`), 1)                     AS avg_pm25,
               ROUND(AVG(PM10), 1)                        AS avg_pm10
        FROM city_day
        GROUP BY City, date_trunc('MONTH', Date)
        ORDER BY City, month
    """,
    "pollutant_stats": """
        SELECT pollutant,
               COUNT(value)                               AS n,
               ROUND(AVG(value), 2)                       AS mean,
               ROUND(STDDEV(value), 2)                    AS stddev,
               ROUND(percentile_approx(value, 0.5), 2)    AS p50,
               ROUND(percentile_approx(value, 0.95), 2)   AS p95,
               ROUND(MAX(value), 2)                       AS max
        FROM (
            SELECT stack(7, 'PM2.5', `PM2.5`, 'PM10', PM10, 'NO2', NO2, 'SO2', SO2,
                            'CO', CO, 'O3', O3, 'AQI', AQI) AS (pollutant, value)
            FROM city_day
        ) unpivoted
        GROUP BY pollutant
        ORDER BY pollutant
    """,
    "yearly_categories": """
        SELECT Year, AQI_Category, COUNT(*) AS days
        FROM city_day
        WHERE AQI_Category IS NOT NULL
        GROUP BY Year, AQI_Category
        ORDER BY Year, AQI_Category
    """,
    "station_hour_profile": """
        SELECT Hour,
               COUNT(*)                                   AS readings,
               ROUND(AVG(`PM2.5`), 2)                     AS avg_pm25,
               ROUND(AVG(NO2), 2)                         AS avg_no2,
               ROUND(AVG(O3), 2)                          AS avg_o3,
               COUNT(DISTINCT StationId)                  AS stations
        FROM station_hour
        GROUP BY Hour
        ORDER BY Hour
    """,
}


def main() -> None:
    with RunReport("spark_sql_run", "Spark SQL demo") as report:
        spark = get_spark("GeoPulse-SQL")
        report.data.update(engine=f"Apache Spark {spark.version}", master=spark.sparkContext.master)
        print(f"Engine: Apache Spark {spark.version}")

        city_day = spark.read.parquet(str(config.CITY_DAY_PARQUET))
        station_hour = spark.read.parquet(str(config.STATION_HOUR_DIR))   # year=* partition discovery
        city_day.printSchema()
        report.data["schemas"] = {
            "city_day": city_day._jdf.schema().treeString(),
            "station_hour": station_hour._jdf.schema().treeString(),
        }
        city_day.createOrReplaceTempView("city_day")
        station_hour.createOrReplaceTempView("station_hour")
        counts = {"city_day": city_day.count(), "station_hour": station_hour.count()}
        report.data["input_rows"] = counts
        print(f"Temp views: city_day ({counts['city_day']:,} rows), station_hour ({counts['station_hour']:,} rows)")

        outputs, results = [], {}
        for name, sql in QUERIES.items():
            result = spark.sql(sql)
            pdf = result.toPandas()                       # small aggregated results only
            csv_path = config.TABLES_DIR / f"spark_sql_{name}.csv"
            pdf.to_csv(csv_path, index=False)
            outputs.append(config.rel(csv_path))
            results[name] = {"rows": len(pdf), "sql": " ".join(sql.split())}
            print(f"\n--- {name} ({len(pdf)} rows) -> {config.rel(csv_path)}")
            print(pdf.head(8).to_string(index=False))

        # Spark-native persistence of the largest result (partitioned Parquet)
        parquet_dir = config.TABLES_DIR / "spark_sql_monthly_city.parquet"
        spark.sql(QUERIES["monthly_city"]).write.mode("overwrite").parquet(str(parquet_dir))
        outputs.append(config.rel(parquet_dir))

        report.data.update(queries=results, outputs=outputs)
        spark.stop()


if __name__ == "__main__":
    main()
