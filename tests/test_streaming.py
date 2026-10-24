"""
Unit Tests for GeoPulse Streaming Schema & Consumer Validation
"""

import pytest
from src.streaming.event_schema import validate_streaming_event, enrich_with_replay_metadata
from src.streaming.spark_streaming_consumer import compute_time_window_aggregations


def test_validate_valid_event():
    valid_event = {
        "City": "Delhi",
        "event_timestamp": "2020-05-01T12:00:00Z",
        "AQI": 240.0,
        "PM2.5": 95.0
    }
    is_valid, reason = validate_streaming_event(valid_event)
    assert is_valid is True
    assert reason is None


def test_validate_invalid_event_missing_field():
    invalid_event = {
        "event_timestamp": "2020-05-01T12:00:00Z",
        "AQI": 240.0
    }
    is_valid, reason = validate_streaming_event(invalid_event)
    assert is_valid is False
    assert "Missing mandatory field 'City'" in reason


def test_validate_out_of_bounds_metric():
    anomalous_event = {
        "City": "Mumbai",
        "event_timestamp": "2020-05-01T12:00:00Z",
        "AQI": 99999.0  # Impossible value
    }
    is_valid, reason = validate_streaming_event(anomalous_event)
    assert is_valid is False
    assert "exceeds physical range limits" in reason


def test_enrich_with_replay_metadata():
    raw = {"City": "Bengaluru", "event_timestamp": "2020-05-01T12:00:00Z"}
    enriched = enrich_with_replay_metadata(raw, sequence_num=42)

    assert enriched["data_mode"] == "REPLAYED_HISTORICAL_DATA"
    assert enriched["stream_sequence_id"] == 42
    assert "emitted_at_utc" in enriched


def test_compute_time_window_aggregations():
    events = [
        {"City": "Delhi", "event_timestamp": "2020-01-01T10:15:00Z", "AQI": 300, "PM2.5": 140},
        {"City": "Delhi", "event_timestamp": "2020-01-01T10:45:00Z", "AQI": 320, "PM2.5": 160},
        {"City": "Delhi", "event_timestamp": "2020-01-01T11:15:00Z", "AQI": 200, "PM2.5": 90}
    ]
    windows = compute_time_window_aggregations(events, window_size_hours=1)
    
    assert len(windows) == 2
    # First window should aggregate 2 events with avg AQI = 310
    w1 = [w for w in windows if "10:00:00" in w["window_start"]][0]
    assert w1["event_count"] == 2
    assert w1["avg_aqi"] == 310.0
    assert w1["severe_air_alerts"] == 2
