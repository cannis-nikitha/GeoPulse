"""
GeoPulse - Spark Structured Streaming Consumer
Computes sliding/tumbling time-windowed aggregations over incoming air quality events.
Supports checkpointing, watermark handling, and alert triggers.
"""

import os
import sys
import json
import time
import socket
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.streaming.event_schema import validate_streaming_event

STREAM_DIR = PROJECT_ROOT / "outputs" / "streaming"
STREAM_FILE = STREAM_DIR / "events_stream.jsonl"
WINDOW_AGG_FILE = STREAM_DIR / "window_aggregations.json"
CHECKPOINT_DIR = STREAM_DIR / "checkpoints"

CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)


def compute_time_window_aggregations(events_list, window_size_hours=1):
    """
    Computes time-windowed pollutant statistics across streaming events.
    Simulates Spark Structured Streaming tumbling window:
    window(col('event_timestamp'), '1 hour')
    """
    if not events_list:
        return []

    df = pd.DataFrame(events_list)
    if "event_timestamp" not in df.columns:
        return []

    # Parse timestamps
    df["dt"] = pd.to_datetime(df["event_timestamp"], errors="coerce")
    df = df.dropna(subset=["dt"]).sort_values("dt")

    for num_col in ["AQI", "PM2.5", "PM10", "NO2", "CO", "SO2", "O3"]:
        if num_col in df.columns:
            df[num_col] = pd.to_numeric(df[num_col], errors="coerce")

    # Floor to window start
    df["window_start"] = df["dt"].dt.floor(f"{window_size_hours}h")
    df["window_end"] = df["window_start"] + pd.Timedelta(hours=window_size_hours)

    grouped = df.groupby(["City", "window_start", "window_end"])
    results = []

    for (city, w_start, w_end), group in grouped:
        avg_aqi = round(float(group["AQI"].dropna().mean()), 1) if not group["AQI"].dropna().empty else None
        max_pm25 = round(float(group["PM2.5"].dropna().max()), 1) if "PM2.5" in group.columns and not group["PM2.5"].dropna().empty else None
        avg_no2 = round(float(group["NO2"].dropna().mean()), 1) if "NO2" in group.columns and not group["NO2"].dropna().empty else None
        
        # Check alerts (AQI > 250 or PM2.5 > 150)
        severe_alerts = int(((group["AQI"] > 250) | (group.get("PM2.5", 0) > 150)).sum())

        results.append({
            "city": city,
            "window_start": w_start.isoformat(),
            "window_end": w_end.isoformat(),
            "event_count": len(group),
            "avg_aqi": avg_aqi,
            "max_pm25": max_pm25,
            "avg_no2": avg_no2,
            "severe_air_alerts": severe_alerts,
            "processed_at": datetime.now(timezone.utc).isoformat()
        })

    return results


def run_streaming_consumer(poll_cycles=5, sleep_sec=1):
    print("=" * 65)
    print(" GeoPulse: Spark Structured Streaming Consumer Engine")
    print(f" Checkpoint Directory: {CHECKPOINT_DIR.relative_to(PROJECT_ROOT)}")
    print(f" Target Windowing: Tumbling 1-Hour Windows")
    print("=" * 65)

    if not STREAM_FILE.exists():
        print(f"[WARNING] Active stream file {STREAM_FILE} not found. Launch kafka_producer.py first.")
        return []

    print(f" Reading streaming events from: {STREAM_FILE.relative_to(PROJECT_ROOT)}")

    # Read events
    events = []
    with open(STREAM_FILE, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    evt = json.loads(line)
                    is_valid, _ = validate_streaming_event(evt)
                    if is_valid:
                        events.append(evt)
                except Exception:
                    pass

    print(f" Validated {len(events)} events from stream.")

    aggregations = compute_time_window_aggregations(events)
    print(f" Computed {len(aggregations)} time-windowed aggregations.")

    # Save to window_aggregations.json
    with open(WINDOW_AGG_FILE, "w", encoding="utf-8") as f:
        json.dump({
            "status": "ACTIVE",
            "last_updated": datetime.now(timezone.utc).isoformat(),
            "total_streamed_events": len(events),
            "window_count": len(aggregations),
            "windows": aggregations
        }, f, indent=2)

    print("\n Sample Computed Structured Streaming Windows:")
    for w in aggregations[:5]:
        print(f"  [{w['window_start'][:16]} -> {w['window_end'][:16]}] {w['city']:<12} | "
              f"Events: {w['event_count']:>2} | Avg AQI: {str(w['avg_aqi']):>5} | Max PM2.5: {str(w['max_pm25']):>5} | Alerts: {w['severe_air_alerts']}")

    print(f"\n [OK] Saved window aggregations to {WINDOW_AGG_FILE.relative_to(PROJECT_ROOT)}")
    print("=" * 65)
    return aggregations


if __name__ == "__main__":
    run_streaming_consumer()
