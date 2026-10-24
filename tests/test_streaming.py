"""Tests for the streaming event schema (build + validate) and replay metadata."""

import json

import pandas as pd
import pytest

from src.streaming.event_schema import (
    DATA_MODE, build_event, stamp_for_replay, validate_event,
)


def _record(**over):
    rec = {"City": "Delhi", "Datetime": pd.Timestamp("2020-06-30 13:00:00"), "AQI": 120.0,
           "PM2.5": 41.2, "PM10": float("nan"), "AQI_Category": "Moderate",
           "source_file": "city_hour.csv", "source_line": 99}
    rec.update(over)
    return rec


def test_build_event_city_hour():
    evt = build_event(_record(), "city_hour")
    assert evt["event_id"] == "city_hour:Delhi:2020063013"
    assert evt["observed_at"] == "2020-06-30T13:00:00+05:30"   # IST, never 'Z'
    assert evt["data_mode"] == DATA_MODE
    assert evt["source_type"] == "city" and evt["station_id"] is None
    assert evt["pm25"] == 41.2 and evt["pm10"] is None          # NaN -> null, not 0
    assert evt["source_line"] == 99
    json.dumps(evt)
    assert validate_event(evt) == (True, None)


def test_build_event_station_hour():
    evt = build_event(_record(StationId="DL001"), "station_hour")
    assert evt["source_type"] == "station"
    assert evt["entity_id"] == "DL001" and evt["station_id"] == "DL001"
    assert validate_event(evt)[0]


@pytest.mark.parametrize("mutate,reason", [
    (lambda e: e.pop("entity_id"), "missing required field 'entity_id'"),
    (lambda e: e.update(observed_at="2020-06-30 13:00"), "UTC offset"),
    (lambda e: e.update(observed_at="yesterday"), "invalid observed_at"),
    (lambda e: e.update(aqi=-4.0), "outside valid range"),
    (lambda e: e.update(pm25="high"), "must be numeric"),
    (lambda e: e.update(data_mode="LIVE"), "unexpected data_mode"),
    (lambda e: e.update(aqi_category="Hazardous"), "unknown aqi_category"),
])
def test_validate_event_rejects_malformed(mutate, reason):
    evt = build_event(_record(), "city_hour")
    mutate(evt)
    ok, why = validate_event(evt)
    assert not ok and reason in why


def test_validate_event_rejects_event_without_measurements():
    evt = build_event(_record(AQI=None, **{"PM2.5": None}), "city_hour")
    assert validate_event(evt) == (False, "event carries no measurements")


def test_validate_event_rejects_non_object():
    assert validate_event(["not", "a", "dict"])[0] is False


def test_stamp_for_replay_keeps_observation_time_separate():
    evt = build_event(_record(), "city_hour")
    stamped = stamp_for_replay(evt, 7)
    assert stamped["replay_seq"] == 7
    assert stamped["observed_at"] == evt["observed_at"]
    assert stamped["replayed_at_utc"].endswith("+00:00")
    assert "replay_seq" not in evt   # original untouched
