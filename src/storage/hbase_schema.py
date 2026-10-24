"""
GeoPulse HBase Wide-Column Storage Architecture
Defines schema specifications, column families, and row-key hashing algorithms.
"""

from datetime import datetime
import time

TABLE_NAME = "air_quality"

# Maximum 13-digit epoch timestamp for reverse-timestamp indexing
MAX_TIMESTAMP_MS = 9999999999999

COLUMN_FAMILIES = {
    "m": {  # Measurements column family (compact name for I/O efficiency)
        "description": "Continuous ambient air quality and sensor readings",
        "columns": [
            "aqi", "pm25", "pm10", "no", "no2", "nox", "nh3", "co", "so2", "o3",
            "benzene", "toluene", "xylene"
        ],
        "max_versions": 3,
        "compression": "SNAPPY"
    },
    "meta": {  # Metadata column family
        "description": "Provenance, spatial identity, and processing audit flags",
        "columns": [
            "city", "station_id", "event_time", "ingestion_time", "aqi_bucket",
            "quality_flag", "source_file", "replay_mode"
        ],
        "max_versions": 1,
        "compression": "SNAPPY"
    }
}


def generate_hbase_row_key(entity_id: str, timestamp_str_or_dt) -> str:
    """
    Constructs an optimized HBase row key for time-series range scans.
    Format: <entity_id>#<reversed_timestamp>
    
    HBase stores rows in ascending lexicographical order.
    By subtracting the event epoch from MAX_TIMESTAMP_MS, the newest events
    have smaller reverse timestamps and sort first.
    """
    if isinstance(timestamp_str_or_dt, str):
        # Parse ISO or standard string
        try:
            dt = datetime.fromisoformat(timestamp_str_or_dt.replace("Z", "+00:00"))
        except Exception:
            try:
                dt = datetime.strptime(timestamp_str_or_dt, "%Y-%m-%d %H:%M:%S")
            except Exception:
                dt = datetime.strptime(timestamp_str_or_dt, "%Y-%m-%d")
    else:
        dt = timestamp_str_or_dt

    epoch_ms = int(dt.timestamp() * 1000)
    reverse_ts = MAX_TIMESTAMP_MS - epoch_ms
    
    clean_entity = entity_id.strip().upper().replace(" ", "_")
    return f"{clean_entity}#{reverse_ts:013d}"


def parse_hbase_row_key(row_key: str) -> dict:
    """Deconstructs an HBase row key back into entity and datetime."""
    parts = row_key.split("#")
    if len(parts) != 2:
        return {"entity": row_key, "timestamp": None}
    
    entity = parts[0]
    reverse_ts = int(parts[1])
    epoch_ms = MAX_TIMESTAMP_MS - reverse_ts
    dt = datetime.fromtimestamp(epoch_ms / 1000.0)
    return {
        "entity": entity,
        "epoch_ms": epoch_ms,
        "datetime": dt.isoformat()
    }
