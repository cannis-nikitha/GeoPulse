"""
GeoPulse ETL Pipeline Orchestrator
Processes raw air quality records into structured, validated datasets.
"""

import os
import json
import time
from pathlib import Path
from datetime import datetime
import pandas as pd

from src.etl.cleaner import clean_city_day_data, clean_city_hour_data, clean_stations_metadata

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
REPORTS_DIR = PROJECT_ROOT / "outputs" / "reports"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
REPORTS_DIR.mkdir(parents=True, exist_ok=True)


def run_etl_pipeline(max_hourly_rows=50000):
    start_time = time.time()
    print("=" * 65)
    print(" GeoPulse Big Data ETL Pipeline Starting")
    print(f" Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 65)

    summary = {
        "status": "IN_PROGRESS",
        "started_at": datetime.utcnow().isoformat() + "Z",
        "steps": {},
        "outputs_generated": []
    }

    # Step 1: Process city_day.csv (Core Baseline)
    city_day_path = RAW_DIR / "city_day.csv"
    if city_day_path.exists():
        print("-> [1/4] Processing city_day.csv baseline...")
        raw_city_day = pd.read_csv(city_day_path, low_memory=False)
        clean_city_day, log_day = clean_city_day_data(raw_city_day, source_file="city_day.csv")

        # Save to CSV
        csv_out = PROCESSED_DIR / "city_day_clean.csv"
        clean_city_day.to_csv(csv_out, index=False)
        summary["outputs_generated"].append(str(csv_out.relative_to(PROJECT_ROOT)))

        # Save to Parquet
        parquet_out = PROCESSED_DIR / "city_day_clean.parquet"
        clean_city_day.to_parquet(parquet_out, index=False)
        summary["outputs_generated"].append(str(parquet_out.relative_to(PROJECT_ROOT)))

        summary["steps"]["city_day"] = {
            "status": "SUCCESS",
            **log_day
        }
        print(f"   [OK] city_day: {log_day['initial_rows']:,} raw -> {log_day['final_rows']:,} clean records saved.")
    else:
        print("   [SKIP] city_day.csv not found.")
        summary["steps"]["city_day"] = {"status": "FILE_NOT_FOUND"}

    # Step 2: Process stations.csv
    stations_path = RAW_DIR / "stations.csv"
    if stations_path.exists():
        print("-> [2/4] Processing stations metadata...")
        raw_stations = pd.read_csv(stations_path, low_memory=False)
        clean_stations, log_stations = clean_stations_metadata(raw_stations, source_file="stations.csv")

        stations_csv_out = PROCESSED_DIR / "stations_clean.csv"
        clean_stations.to_csv(stations_csv_out, index=False)
        summary["outputs_generated"].append(str(stations_csv_out.relative_to(PROJECT_ROOT)))

        summary["steps"]["stations"] = {
            "status": "SUCCESS",
            **log_stations
        }
        print(f"   [OK] stations: {log_stations['final_rows']} stations cataloged across {log_stations['unique_cities_represented']} cities.")
    else:
        print("   [SKIP] stations.csv not found.")
        summary["steps"]["stations"] = {"status": "FILE_NOT_FOUND"}

    # Step 3: Process city_hour.csv (Hourly streaming source & sample)
    city_hour_path = RAW_DIR / "city_hour.csv"
    if city_hour_path.exists():
        print(f"-> [3/4] Processing city_hour.csv (Sampling top {max_hourly_rows:,} records for high-speed streaming)...")
        # Read limited chunk to avoid blocking on huge dataset
        raw_city_hour = pd.read_csv(city_hour_path, nrows=max_hourly_rows, low_memory=False)
        clean_city_hour, log_hour = clean_city_hour_data(raw_city_hour, source_file="city_hour.csv")

        hour_csv_out = PROCESSED_DIR / "city_hour_sample_clean.csv"
        clean_city_hour.to_csv(hour_csv_out, index=False)
        summary["outputs_generated"].append(str(hour_csv_out.relative_to(PROJECT_ROOT)))

        # Also output newline-delimited JSON for Kafka & Spark streaming replay
        json_events_out = PROCESSED_DIR / "streaming_sample_events.json"
        
        # Select key columns for streaming events
        stream_cols = [
            'City', 'Datetime_iso', 'Date', 'Hour', 'AQI', 'AQI_Bucket_Clean',
            'PM2.5', 'PM10', 'NO2', 'CO', 'SO2', 'O3', 'etl_processed_at'
        ]
        available_stream_cols = [c for c in stream_cols if c in clean_city_hour.columns]
        events_df = clean_city_hour[available_stream_cols].rename(columns={
            'Datetime_iso': 'event_timestamp',
            'AQI_Bucket_Clean': 'aqi_category'
        })
        
        # Write json lines
        events_df.to_json(json_events_out, orient="records", lines=True, date_format="iso")
        summary["outputs_generated"].append(str(json_events_out.relative_to(PROJECT_ROOT)))

        summary["steps"]["city_hour_streaming"] = {
            "status": "SUCCESS",
            "events_generated": len(events_df),
            **log_hour
        }
        print(f"   [OK] city_hour streaming sample: {len(events_df):,} JSON events generated for replay.")
    else:
        print("   [SKIP] city_hour.csv not found.")
        summary["steps"]["city_hour_streaming"] = {"status": "FILE_NOT_FOUND"}

    # Step 4: Finalize Quality Summary and Metrics
    elapsed = round(time.time() - start_time, 2)
    summary["status"] = "SUCCESS"
    summary["completed_at"] = datetime.utcnow().isoformat() + "Z"
    summary["duration_seconds"] = elapsed

    # Save summary JSON
    summary_path = REPORTS_DIR / "etl_quality_summary.json"
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    # Save summary Markdown
    summary_md_path = REPORTS_DIR / "etl_quality_summary.md"
    with open(summary_md_path, "w", encoding="utf-8") as f:
        f.write("# GeoPulse ETL Pipeline Quality Summary\n\n")
        f.write(f"- **Execution Status**: `{summary['status']}`\n")
        f.write(f"- **Runtime**: {elapsed} seconds\n")
        f.write(f"- **Timestamp**: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")
        f.write("## Steps Summary\n\n")
        for step, details in summary["steps"].items():
            f.write(f"### Step: `{step}`\n")
            f.write(f"- Status: `{details.get('status')}`\n")
            if "initial_rows" in details:
                f.write(f"- Records: {details.get('initial_rows', 0):,} raw -> {details.get('final_rows', 0):,} clean ({details.get('retained_percentage', 0)}% retained)\n")
            if "duplicates_removed" in details:
                f.write(f"- Duplicates Removed: {details.get('duplicates_removed', 0):,}\n")
            if "outliers_flagged" in details:
                f.write(f"- Physical Limit Violations: {details.get('outliers_flagged')}\n")
            f.write("\n")
        f.write("## Generated Artifacts\n\n")
        for art in summary["outputs_generated"]:
            f.write(f"- `{art}`\n")

    print(f"\n[SUCCESS] ETL Pipeline Completed in {elapsed}s.")
    print(f"Reports saved to {summary_path.relative_to(PROJECT_ROOT)}")
    print("=" * 65)
    return summary


if __name__ == "__main__":
    run_etl_pipeline()
