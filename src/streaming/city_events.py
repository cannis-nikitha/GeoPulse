"""
Smart-city stream event schema (version 1), shared by the producer and the Spark consumer.

{
  "schema_version": 1,
  "event_type": "incident" | "pollution" | "weather",
  "event_id": "incident:NYPD-4604387",           # stable id -> duplicates are detectable
  "data_origin": "REAL" | "SIMULATED",
  "data_mode": "HISTORICAL_REPLAY" | "SIMULATED", # never presented as a live feed
  "event_time": "2023-02-08T23:00:00-05:00",      # observation time with UTC offset
  "entity_id": "NYPD-4604387" | "36-061-0135" | "Manhattan",
  "lat": 40.75, "lon": -73.98, "area_id": "NTA-MN0502",
  # incident:  severity, persons_injured, persons_killed, involves
  # pollution: parameter (pm25|no2), value, unit
  # weather:   temperature_c, precipitation_mm
  "published_at_utc": "..."                         # added by the producer
}
"""

from __future__ import annotations

import math
from datetime import datetime

SCHEMA_VERSION = 1
EVENT_TYPES = ("incident", "pollution", "weather")
DATA_MODES = ("HISTORICAL_REPLAY", "SIMULATED")
DATA_ORIGINS = ("REAL", "SIMULATED")
SEVERITIES = ("property_damage", "injury", "fatal")


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def validate(e) -> tuple[bool, str | None]:
    if not isinstance(e, dict):
        return False, "payload is not a JSON object"
    for f in ("schema_version", "event_type", "event_id", "data_origin", "data_mode", "event_time", "entity_id"):
        if e.get(f) in (None, ""):
            return False, f"missing {f}"
    if e["schema_version"] != SCHEMA_VERSION:
        return False, "unsupported schema_version"
    if e["event_type"] not in EVENT_TYPES:
        return False, "unknown event_type"
    if e["data_mode"] not in DATA_MODES or e["data_origin"] not in DATA_ORIGINS:
        return False, "invalid data_mode/data_origin"
    if e["data_origin"] == "SIMULATED" and e["data_mode"] != "SIMULATED":
        return False, "simulated data must use data_mode SIMULATED"
    try:
        ts = datetime.fromisoformat(str(e["event_time"]))
    except ValueError:
        return False, "invalid event_time"
    if ts.tzinfo is None:
        return False, "event_time must carry a UTC offset"
    lat, lon = _num(e.get("lat")), _num(e.get("lon"))
    if (lat is None) != (lon is None) or (lat is not None and not (-90 <= lat <= 90 and -180 <= lon <= 180)):
        return False, "invalid coordinates"
    t = e["event_type"]
    if t == "incident":
        if e.get("severity") not in SEVERITIES:
            return False, "invalid severity"
        if any((_num(e.get(k)) or 0) < 0 for k in ("persons_injured", "persons_killed")):
            return False, "negative casualty count"
    elif t == "pollution":
        if e.get("parameter") not in ("pm25", "no2"):
            return False, "invalid pollution parameter"
        v = _num(e.get("value"))
        if v is None or v < -10 or v > 1000:
            return False, "pollution value missing or implausible"
    elif t == "weather":
        temp, p = _num(e.get("temperature_c")), _num(e.get("precipitation_mm"))
        if temp is None and p is None:
            return False, "weather event without measurements"
        if (temp is not None and not -40 <= temp <= 50) or (p is not None and not 0 <= p <= 200):
            return False, "weather value outside plausible range"
    return True, None
