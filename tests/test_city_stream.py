"""Smart-city streaming: event validation, alert rules, stale-sensor isolation, simulator labelling."""

from datetime import datetime, timedelta, timezone

import pytest

from src.streaming import city_consumer as cc
from src.streaming.city_events import validate
from src.streaming.city_simulator import simulated_events

T0 = datetime(2021, 7, 4, 20, 0, tzinfo=timezone.utc)


def ev(**over):
    e = {"schema_version": 1, "event_type": "pollution", "event_id": "pollution:S1:pm25:2021070420",
         "data_origin": "REAL", "data_mode": "HISTORICAL_REPLAY", "event_time": T0.isoformat(), "entity_id": "S1",
         "lat": 40.8, "lon": -73.9, "parameter": "pm25", "value": 12.0, "unit": "ug/m3"}
    e.update(over)
    return e


@pytest.mark.parametrize("mutate,reason", [
    ({"event_time": "2021-07-04 20:00"}, "event_time must carry a UTC offset"),
    ({"event_type": "earthquake"}, "unknown event_type"),
    ({"data_origin": "SIMULATED"}, "simulated data must use data_mode SIMULATED"),
    ({"value": -500}, "pollution value missing or implausible"),
    ({"lat": 95}, "invalid coordinates"),
    ({"event_type": "incident", "severity": "catastrophic"}, "invalid severity"),
])
def test_validate_rejections(mutate, reason):
    assert validate(ev(**mutate)) == (False, reason)


def test_validate_accepts_good_events():
    assert validate(ev()) == (True, None)
    assert validate(ev(event_type="weather", temperature_c=25.0, precipitation_mm=0.0))[0]


def row(**over):
    r = {"event_type": "pollution", "event_id": "e1", "entity_id": "S1", "area_id": "NTA-X", "ts": T0,
         "lat": 40.8, "lon": -73.9, "parameter": "pm25", "value": 12.0, "unit": "ug/m3", "severity": None,
         "persons_injured": None, "persons_killed": None, "data_origin": "REAL", "data_mode": "HISTORICAL_REPLAY"}
    r.update(over)
    return r


def test_pollution_threshold_rule_and_unique_key():
    out = cc.event_rules([row(value=158.8), row(value=10.0, event_id="e2")])
    assert len(out) == 1 and out[0]["rule"] == "pollution_threshold"
    assert out[0]["alert_key"] == "pollution_threshold|e1" and out[0]["threshold"] == 35.5


def test_severe_incident_rule():
    rows = [row(event_type="incident", severity="fatal", persons_injured=0, persons_killed=1, event_id="i1"),
            row(event_type="incident", severity="injury", persons_injured=3, persons_killed=0, event_id="i2"),
            row(event_type="incident", severity="injury", persons_injured=1, persons_killed=0, event_id="i3")]
    assert [a["alert_key"] for a in cc.event_rules(rows)] == ["severe_incident|i1", "severe_incident|i2"]


class FakeConn:
    def transaction(self):
        import contextlib
        return contextlib.nullcontext()

    def execute(self, *a, **k):
        return None


def test_stale_sensor_is_evaluated_within_the_same_data_mode():
    cc.last_seen.clear()
    cc.state["max_event_time_by_mode"] = {}
    real = row(entity_id="REAL-1", ts=T0)
    sim = row(entity_id="SIM-1", ts=T0 + timedelta(days=900), data_mode="SIMULATED", data_origin="SIMULATED")
    for r in (real, sim):
        m = cc.state["max_event_time_by_mode"]
        m[r["data_mode"]] = max(m.get(r["data_mode"], r["ts"]), r["ts"])
    # far-future simulated events must not make the real sensor look stale
    assert cc.stale_rules(FakeConn(), [real, sim]) == []
    later = row(entity_id="REAL-2", ts=T0 + timedelta(hours=5))
    cc.state["max_event_time_by_mode"]["HISTORICAL_REPLAY"] = later["ts"]
    alerts = cc.stale_rules(FakeConn(), [later])
    assert [a["entity_id"] for a in alerts] == ["REAL-1"] and alerts[0]["data_mode"] == "HISTORICAL_REPLAY"
    assert cc.stale_rules(FakeConn(), []) == []          # no repeated alert for the same silence


def test_simulator_labels_and_injects_defects():
    events = simulated_events(hours=12, seed=1, late_share=0.05, dup_share=0.05, drop_sensor="SIM-003")
    assert {e["data_origin"] for e in events} == {"SIMULATED"} and {e["data_mode"] for e in events} == {"SIMULATED"}
    ids = [e["event_id"] for e in events]
    assert len(ids) > len(set(ids))                       # duplicates injected
    times = [e["event_time"] for e in events]
    assert times != sorted(times)                         # late (out-of-order) events injected
    assert all(validate(e)[0] for e in events)
