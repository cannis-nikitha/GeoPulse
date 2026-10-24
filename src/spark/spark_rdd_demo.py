"""
GeoPulse - Spark RDD demonstration (real Apache Spark, no emulation).

Source: data/processed/city_day_clean.csv (plain text, produced by run_etl.py)
Run:    docker compose exec spark spark-submit src/spark/spark_rdd_demo.py
        (or .\\scripts\\run_spark_jobs.ps1 rdd)

Shows
  * sc.textFile            - load a real CSV as an RDD of lines
  * map / filter           - parse, drop header, keep valid PM2.5
  * reduceByKey            - per-city (sum, count) -> mean PM2.5
  * mapValues / sortBy     - derive and rank
  * count / take / collect - actions (collect only on 26-row results)

Outputs
  outputs/tables/rdd_city_pm25_summary.csv
  outputs/reports/spark_rdd_run.json
"""

from __future__ import annotations

import csv
import io
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.spark.common import RunReport, get_spark

POOR_OR_WORSE = {"Poor", "Very Poor", "Severe"}   # CPCB AQI > 200


def parse_lines(lines):
    """mapPartitions parser: CSV text lines -> dict records (header handled by caller)."""
    reader = csv.reader(lines)
    for row in reader:
        yield row


def to_float(value: str):
    try:
        return float(value) if value not in ("", None) else None
    except ValueError:
        return None


def main() -> None:
    with RunReport("spark_rdd_run", "Spark RDD demo") as report:
        spark = get_spark("GeoPulse-RDD")
        sc = spark.sparkContext
        report.data.update(engine=f"Apache Spark {sc.version}", master=sc.master,
                           source=config.rel(config.CITY_DAY_CSV))
        print(f"Engine: Apache Spark {sc.version} · master {sc.master}")

        lines = sc.textFile(str(config.CITY_DAY_CSV), minPartitions=4)
        header_line = lines.first()                                   # action
        header = next(csv.reader(io.StringIO(header_line)))
        idx = {name: i for i, name in enumerate(header)}

        rows = (lines.filter(lambda ln: ln != header_line)            # transformation
                     .mapPartitions(parse_lines))                     # transformation
        records = rows.map(lambda r: {                                 # transformation
            "city": r[idx["City"]],
            "date": r[idx["Date"]],
            "pm25": to_float(r[idx["PM2.5"]]),
            "aqi": to_float(r[idx["AQI"]]),
            "category": r[idx["AQI_Category"]] or None,
        }).cache()

        total = records.count()                                        # action
        partitions = records.getNumPartitions()
        print(f"[count] {total:,} records in {partitions} partitions")

        valid_pm25 = records.filter(lambda r: r["pm25"] is not None)   # transformation
        n_valid = valid_pm25.count()                                   # action
        print(f"[filter] {n_valid:,} records with a valid PM2.5 ({total - n_valid:,} missing)")

        sums = (valid_pm25.map(lambda r: (r["city"], (r["pm25"], 1)))  # map -> pair RDD
                          .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))
        means = sums.mapValues(lambda s: (round(s[0] / s[1], 2), s[1]))
        ranked = means.sortBy(lambda kv: kv[1][0], ascending=False)

        top5 = ranked.take(5)                                          # action
        print("[take(5)] highest mean PM2.5 (µg/m³):")
        for city, (mean, n) in top5:
            print(f"   {city:<18} {mean:>7.2f}  (n={n:,})")

        poor_days = (records.filter(lambda r: r["category"] in POOR_OR_WORSE)
                            .map(lambda r: (r["city"], 1))
                            .reduceByKey(lambda a, b: a + b))
        aqi_days = (records.filter(lambda r: r["aqi"] is not None)
                           .map(lambda r: (r["city"], 1))
                           .reduceByKey(lambda a, b: a + b))
        joined = aqi_days.leftOuterJoin(poor_days).mapValues(lambda v: (v[0], v[1] or 0))

        city_means = dict(ranked.collect())                            # action, 26 rows
        city_poor = dict(joined.collect())                             # action, 26 rows

        out = config.TABLES_DIR / "rdd_city_pm25_summary.csv"
        with open(out, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["City", "Mean_PM2_5", "PM2_5_Samples", "AQI_Days", "Poor_or_Worse_Days",
                        "Poor_or_Worse_Share"])
            for city, (mean, n) in sorted(city_means.items(), key=lambda kv: -kv[1][0]):
                days, poor = city_poor.get(city, (0, 0))
                w.writerow([city, mean, n, days, poor, round(poor / days, 4) if days else ""])
        print(f"[collect] wrote {config.rel(out)}")

        report.data.update(
            records=total, partitions=partitions, valid_pm25=n_valid,
            top5_pm25=[{"city": c, "mean_pm25": m, "samples": n} for c, (m, n) in top5],
            cities=len(city_means), outputs=[config.rel(out)],
            lineage=ranked.toDebugString().decode("utf-8", "replace"),
            operations={"transformations": ["textFile", "filter", "mapPartitions", "map", "reduceByKey",
                                            "mapValues", "sortBy", "leftOuterJoin", "cache"],
                        "actions": ["first", "count", "take", "collect"]},
        )
        spark.stop()


if __name__ == "__main__":
    main()
