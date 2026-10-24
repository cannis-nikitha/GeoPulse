"""
GeoPulse HBase wide-column schema.

Tables
  air_quality          one row per replayed observation event
  air_quality_windows  one row per 1-hour tumbling-window aggregate (Structured Streaming)

Row key  <SOURCE>#<ENTITY>#<REVERSE_TS>
  SOURCE      CITY | STATION            keeps city aggregates and stations apart
  ENTITY      upper-case id, spaces -> '_'  (e.g. DELHI, DL001)
  REVERSE_TS  9999999999999 - epoch_ms of the observation (or window start),
              zero-padded to 13 digits so lexicographic order == newest first

Access patterns served by a prefix scan on "<SOURCE>#<ENTITY>#":
  * latest N observations / windows for one city or station (newest first)
  * time-bounded history via start/stop row keys built from reverse timestamps

Column families
  m     measurements (aqi, pm25, pm10, no, no2, nox, nh3, co, so2, o3, benzene, toluene, xylene)
        or window metrics (event_count, avg_aqi, max_aqi, avg_pm25, max_pm25, avg_no2)
  meta  provenance and quality (city, station_id, observed_at, aqi_category, source_file,
        source_line, data_mode, quality_flag, window_start, window_end, processed_at_utc)

Values are stored as UTF-8 strings (HBase stores bytes; strings keep the shell readable).
"""

from __future__ import annotations

from datetime import datetime, timezone

OBS_TABLE = "air_quality"
WINDOW_TABLE = "air_quality_windows"
MAX_TS_MS = 9_999_999_999_999
FAMILIES = {"m": dict(max_versions=1), "meta": dict(max_versions=1)}
TABLES = {OBS_TABLE: FAMILIES, WINDOW_TABLE: FAMILIES}

MEASURE_QUALIFIERS = ("aqi", "pm25", "pm10", "no", "no2", "nox", "nh3", "co", "so2", "o3",
                      "benzene", "toluene", "xylene")
META_QUALIFIERS = ("city", "station_id", "observed_at", "aqi_category", "source_file",
                   "source_line", "data_mode", "event_id")
WINDOW_MEASURES = ("event_count", "avg_aqi", "max_aqi", "avg_pm25", "max_pm25", "avg_no2")


def normalize_entity(entity: str) -> str:
    cleaned = str(entity).strip().upper().replace(" ", "_")
    if not cleaned or "#" in cleaned:
        raise ValueError(f"invalid entity id {entity!r}")
    return cleaned


def to_epoch_ms(ts) -> int:
    """Epoch milliseconds for an ISO string or datetime. Naive values are rejected:
    an offset is required so keys never depend on the machine's local timezone."""
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        raise ValueError("timestamp must be timezone-aware (e.g. 2020-06-30T13:00:00+05:30)")
    return int(ts.timestamp() * 1000)


def row_key(source_type: str, entity: str, ts) -> str:
    source = str(source_type).strip().upper()
    if source not in ("CITY", "STATION"):
        raise ValueError(f"source_type must be CITY or STATION, got {source_type!r}")
    reverse = MAX_TS_MS - to_epoch_ms(ts)
    return f"{source}#{normalize_entity(entity)}#{reverse:013d}"


def entity_prefix(source_type: str, entity: str) -> str:
    return f"{source_type.strip().upper()}#{normalize_entity(entity)}#"


def parse_row_key(key: str) -> dict:
    source, entity, reverse = key.split("#")
    epoch_ms = MAX_TS_MS - int(reverse)
    return {"source_type": source, "entity": entity, "epoch_ms": epoch_ms,
            "timestamp_utc": datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).isoformat()}


def _cell(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, float) and v != v:  # NaN
        return None
    return str(v)


def event_to_cells(event: dict) -> dict[str, str]:
    """Schema-v1 event -> {'cf:qualifier': value}. Missing measurements are omitted (sparse)."""
    cells: dict[str, str] = {}
    for q in MEASURE_QUALIFIERS:
        v = _cell(event.get(q))
        if v is not None:
            cells[f"m:{q}"] = v
    for q in META_QUALIFIERS:
        v = _cell(event.get(q))
        if v is not None:
            cells[f"meta:{q}"] = v
    cells["meta:quality_flag"] = "VALID"
    return cells


def window_to_cells(row: dict) -> dict[str, str]:
    cells = {f"m:{q}": _cell(row.get(q)) for q in WINDOW_MEASURES}
    cells.update({"meta:entity": _cell(row.get("entity_id")), "meta:source_type": _cell(row.get("source_type")),
                  "meta:window_start": _cell(row.get("window_start")),
                  "meta:window_end": _cell(row.get("window_end")),
                  "meta:processed_at_utc": _cell(row.get("processed_at_utc"))})
    return {k: v for k, v in cells.items() if v is not None}


def cells_to_record(cells: dict) -> dict:
    """Decode a happybase row ({b'cf:q': b'v'}) into a flat dict with numeric measures."""
    out = {}
    for k, v in cells.items():
        k = k.decode() if isinstance(k, bytes) else k
        v = v.decode() if isinstance(v, bytes) else v
        fam, q = k.split(":", 1)
        if fam == "m":
            try:
                out[q] = float(v)
            except ValueError:
                out[q] = v
        else:
            out[q] = v
    return out
