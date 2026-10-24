"""
GeoPulse Streaming Event Schema & Validation Module
Defines rigorous schema constraints, rejection handlers, and provenance markers.
"""

from typing import Dict, Any, Tuple, Optional
from datetime import datetime, timezone

REQUIRED_FIELDS = ["City", "event_timestamp"]
EXPECTED_DATA_MODE = "REPLAYED_HISTORICAL_DATA"


def validate_streaming_event(event: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """
    Validates streaming payload.
    Returns: (is_valid, rejection_reason)
    """
    if not isinstance(event, dict):
        return False, "Payload is not a valid JSON object"

    # Check required fields
    for field in REQUIRED_FIELDS:
        if field not in event or event[field] is None:
            return False, f"Missing mandatory field '{field}'"

    # Validate city
    if not isinstance(event["City"], str) or not event["City"].strip():
        return False, "Field 'City' must be a non-empty string"

    # Validate timestamp format
    ts_str = str(event["event_timestamp"]).replace("Z", "+00:00")
    try:
        datetime.fromisoformat(ts_str)
    except Exception:
        try:
            datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
        except Exception:
            return False, f"Invalid event_timestamp '{event['event_timestamp']}'"

    # Validate numeric pollutant values if present
    for metric in ["AQI", "PM2.5", "PM10", "NO2", "CO", "SO2", "O3"]:
        if metric in event and event[metric] is not None:
            try:
                val = float(event[metric])
                if val < 0.0 or val > 2500.0:
                    return False, f"Metric '{metric}' value {val} exceeds physical range limits [0, 2500]"
            except (ValueError, TypeError):
                return False, f"Metric '{metric}' must be numeric"

    return True, None


def enrich_with_replay_metadata(event: Dict[str, Any], sequence_num: int) -> Dict[str, Any]:
    """
    Tags event with explicit provenance as REPLAYED HISTORICAL DATA.
    """
    enriched = dict(event)
    enriched["data_mode"] = EXPECTED_DATA_MODE
    enriched["stream_sequence_id"] = sequence_num
    enriched["emitted_at_utc"] = datetime.now(timezone.utc).isoformat()
    return enriched
