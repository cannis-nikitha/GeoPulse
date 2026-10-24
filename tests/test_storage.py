"""
Unit Tests for GeoPulse Storage Module & HBase Adapters
"""

import pytest
from datetime import datetime
from src.storage.hbase_schema import generate_hbase_row_key, parse_hbase_row_key, MAX_TIMESTAMP_MS
from src.storage.hbase_adapter import HBaseAdapter


def test_row_key_reverse_timestamp_ordering():
    # Newer events must have lexicographically SMALLER row keys so they sort first in HBase
    older_time = "2020-01-01T10:00:00Z"
    newer_time = "2020-01-01T12:00:00Z"

    key_older = generate_hbase_row_key("DELHI", older_time)
    key_newer = generate_hbase_row_key("DELHI", newer_time)

    # In ascending sort order, newer row key must come before older row key
    assert key_newer < key_older


def test_row_key_roundtrip_parsing():
    ts = "2020-05-15T08:30:00"
    row_key = generate_hbase_row_key("MUMBAI", ts)
    parsed = parse_hbase_row_key(row_key)

    assert parsed["entity"] == "MUMBAI"
    assert "2020-05-15" in parsed["datetime"]


def test_hbase_adapter_mock_mode_operations():
    adapter = HBaseAdapter(mock_mode=True)
    assert adapter.is_connected is True

    # Put record
    row_key = adapter.put_record(
        entity_id="DELHI",
        timestamp_str="2020-06-01T10:00:00Z",
        measurements={"AQI": 310, "PM2.5": 145.5},
        metadata={"source": "CPCB_MONITOR", "quality_flag": "VALID"}
    )

    # Retrieve record
    record = adapter.get_record(row_key)
    assert record is not None
    assert record["m:aqi"] == "310"
    assert record["m:pm2.5"] == "145.5"
    assert record["meta:source"] == "CPCB_MONITOR"

    # Scan records
    scans = adapter.scan_latest_by_entity("DELHI", limit=5)
    assert len(scans) == 1
    assert scans[0]["entity"] == "DELHI"


def test_hbase_adapter_physical_connection_status():
    # Attempting connection to a host/port where HBase is not running
    adapter = HBaseAdapter(host="127.0.0.1", port=49123, mock_mode=False)
    assert adapter.is_connected is False
    assert "NOT CONNECTED" in adapter.connection_status
