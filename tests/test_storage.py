"""Tests for the HBase row-key design, cell conversion and adapter connection honesty."""

import pytest

from src.storage.hbase_adapter import HBaseAdapter, HBaseUnavailable
from src.storage.hbase_schema import (
    MAX_TS_MS, cells_to_record, entity_prefix, event_to_cells, normalize_entity, parse_row_key,
    row_key, to_epoch_ms, window_to_cells,
)


def test_row_key_format_and_padding():
    key = row_key("city", "New Delhi", "2020-06-30T13:00:00+05:30")
    source, entity, reverse = key.split("#")
    assert (source, entity) == ("CITY", "NEW_DELHI")
    assert len(reverse) == 13 and reverse.isdigit()


def test_newer_events_sort_first():
    older = row_key("CITY", "Delhi", "2020-01-01T10:00:00+05:30")
    newer = row_key("CITY", "Delhi", "2020-01-01T12:00:00+05:30")
    assert newer < older                      # HBase sorts ascending -> newest first


def test_row_key_is_timezone_correct():
    # the same instant expressed in IST and UTC must produce the same key
    assert row_key("STATION", "DL001", "2020-06-30T13:00:00+05:30") == \
        row_key("STATION", "DL001", "2020-06-30T07:30:00+00:00")


def test_naive_timestamp_rejected():
    with pytest.raises(ValueError):
        to_epoch_ms("2020-06-30T13:00:00")


def test_city_and_station_keys_do_not_collide():
    ts = "2020-06-30T13:00:00+05:30"
    assert row_key("CITY", "DL001", ts) != row_key("STATION", "DL001", ts)
    assert not row_key("STATION", "DL001", ts).startswith(entity_prefix("CITY", "DL001"))


@pytest.mark.parametrize("bad", ["", "  ", "A#B"])
def test_invalid_entities_rejected(bad):
    with pytest.raises(ValueError):
        normalize_entity(bad)


def test_invalid_source_type_rejected():
    with pytest.raises(ValueError):
        row_key("REGION", "X", "2020-01-01T00:00:00+05:30")


def test_parse_row_key_roundtrip():
    key = row_key("CITY", "Mumbai", "2020-05-15T08:30:00+05:30")
    parsed = parse_row_key(key)
    assert parsed["entity"] == "MUMBAI"
    assert parsed["epoch_ms"] == MAX_TS_MS - int(key.split("#")[2])
    assert parsed["timestamp_utc"] == "2020-05-15T03:00:00+00:00"


def test_event_to_cells_is_sparse_and_typed_on_read():
    event = {"aqi": 120.0, "pm25": None, "pm10": float("nan"), "co": 0.9, "city": "Delhi",
             "observed_at": "2020-06-30T13:00:00+05:30", "source_line": 42, "data_mode": "HISTORICAL_REPLAY"}
    cells = event_to_cells(event)
    assert cells["m:aqi"] == "120.0" and cells["m:co"] == "0.9"
    assert "m:pm25" not in cells and "m:pm10" not in cells       # missing stays missing
    assert cells["meta:source_line"] == "42" and cells["meta:quality_flag"] == "VALID"
    raw = {k.encode(): v.encode() for k, v in cells.items()}
    record = cells_to_record(raw)
    assert record["aqi"] == 120.0 and record["city"] == "Delhi"


def test_window_to_cells():
    cells = window_to_cells({"entity_id": "Delhi", "source_type": "city", "window_start": "2020-06-01T10:00:00+05:30",
                             "window_end": "2020-06-01T11:00:00+05:30", "event_count": 3, "avg_aqi": 210.5,
                             "max_aqi": None})
    assert cells["m:event_count"] == "3" and "m:max_aqi" not in cells
    assert cells["meta:window_start"].startswith("2020-06-01T10")


def test_adapter_reports_not_connected_when_server_absent():
    adapter = HBaseAdapter(host="127.0.0.1", port=1, timeout_ms=500)
    assert adapter.connected is False and "NOT CONNECTED" in adapter.status
    with pytest.raises(HBaseUnavailable):
        adapter.connect()
    assert adapter.connected is False
