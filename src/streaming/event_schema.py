"""
GeoPulse streaming event schema (version 1).

One event = one historical hourly observation, replayed through Kafka.
Events are explicitly labelled `data_mode = "HISTORICAL_REPLAY"`: replaying
2015-2020 CPCB records demonstrates a streaming architecture, it does not turn
them into live measurements.

Example
{
  "schema_version": 1,
  "event_id": "city_hour:Delhi:2020063013",
  "data_mode": "HISTORICAL_REPLAY",
  "source_type": "city",              # "city" | "station"
  "entity_id": "Delhi",               # city name or StationId
  "city": "Delhi",
  "station_id": null,
  "observed_at": "2020-06-30T13:00:00+05:30",   # IST, as published by CPCB
  "aqi": 112.0, "aqi_category": "Moderate",
  "pm25": 41.2, "pm10": 98.0, "no": ..., "no2": ..., "nox": ..., "nh3": ...,
  "co": ..., "so2": ..., "o3": ..., "benzene": ..., "toluene": ..., "xylene": ...,
  "source_file": "city_hour.csv", "source_line": 23816
}
The producer adds `replay_seq` and `replayed_at_utc` at publish time.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

from src.config import SOURCE_UTC_OFFSET
from src.etl.schema import AQI_CATEGORY_ORDER, VALID_RANGES

SCHEMA_VERSION = 1
DATA_MODE = "HISTORICAL_REPLAY"

# CSV column -> event field
MEASURE_FIELDS: dict[str, str] = {
    "AQI": "aqi", "PM2.5": "pm25", "PM10": "pm10", "NO": "no", "NO2": "no2", "NOx": "nox",
    "NH3": "nh3", "CO": "co", "SO2": "so2", "O3": "o3",
    "Benzene": "benzene", "Toluene": "toluene", "Xylene": "xylene",
}
FIELD_RANGES = {MEASURE_FIELDS[c]: r for c, r in VALID_RANGES.items() if c in MEASURE_FIELDS}

REQUIRED_FIELDS = ("schema_version", "event_id", "data_mode", "source_type",
                   "entity_id", "observed_at", "source_file")


def _num(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else round(f, 3)


def _ist_iso(ts: Any) -> str:
    """Format a tz-naive IST timestamp (pandas/datetime/str) as ISO-8601 with +05:30."""
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts)
    return ts.strftime("%Y-%m-%dT%H:%M:%S") + SOURCE_UTC_OFFSET


def build_event(record: dict, granularity: str) -> dict:
    """Build a schema-v1 event from one cleaned hourly record (city_hour or station_hour)."""
    is_station = granularity.startswith("station")
    entity = record["StationId"] if is_station else record["City"]
    ts = record["Datetime"]
    event = {
        "schema_version": SCHEMA_VERSION,
        "event_id": f"{granularity}:{entity}:{ts.strftime('%Y%m%d%H')}",
        "data_mode": DATA_MODE,
        "source_type": "station" if is_station else "city",
        "entity_id": str(entity),
        "city": None if record.get("City") is None else str(record.get("City")),
        "station_id": str(record["StationId"]) if is_station else None,
        "observed_at": _ist_iso(ts),
    }
    for col, field in MEASURE_FIELDS.items():
        event[field] = _num(record.get(col))
    cat = record.get("AQI_Category")
    event["aqi_category"] = None if cat is None or (isinstance(cat, float) and math.isnan(cat)) else str(cat)
    event["source_file"] = record.get("source_file", f"{granularity}.csv")
    line = record.get("source_line")
    event["source_line"] = None if line is None else int(line)
    return event


def validate_event(event: Any) -> tuple[bool, str | None]:
    """Validate an event against schema v1. Returns (is_valid, reason)."""
    if not isinstance(event, dict):
        return False, "payload is not a JSON object"
    for f in REQUIRED_FIELDS:
        if event.get(f) in (None, ""):
            return False, f"missing required field '{f}'"
    if event["schema_version"] != SCHEMA_VERSION:
        return False, f"unsupported schema_version {event['schema_version']!r}"
    if event["data_mode"] != DATA_MODE:
        return False, f"unexpected data_mode {event['data_mode']!r}"
    if event["source_type"] not in ("city", "station"):
        return False, f"invalid source_type {event['source_type']!r}"
    try:
        ts = datetime.fromisoformat(str(event["observed_at"]))
    except ValueError:
        return False, f"invalid observed_at {event['observed_at']!r}"
    if ts.tzinfo is None:
        return False, "observed_at must carry a UTC offset"
    has_measure = False
    for field, (lo, hi) in FIELD_RANGES.items():
        v = event.get(field)
        if v is None:
            continue
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return False, f"'{field}' must be numeric"
        if math.isnan(v) or v < lo or v > hi:
            return False, f"'{field}'={v} outside valid range [{lo}, {hi}]"
        has_measure = True
    if not has_measure:
        return False, "event carries no measurements"
    cat = event.get("aqi_category")
    if cat is not None and cat not in AQI_CATEGORY_ORDER:
        return False, f"unknown aqi_category {cat!r}"
    return True, None


def stamp_for_replay(event: dict, seq: int) -> dict:
    """Add replay metadata at publish time (wall-clock UTC, distinct from observed_at)."""
    out = dict(event)
    out["replay_seq"] = seq
    out["replayed_at_utc"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    return out
