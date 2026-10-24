"""Tests for ETL inspection, cleaning, validation and deduplication."""

import json

import numpy as np
import pandas as pd
import pytest

from src.etl import inspect_dataset
from src.etl.cleaner import (
    SchemaError, clean_observations, clean_stations_metadata, completeness,
    validate_and_filter_ranges,
)
from src.etl.pipeline import duplicate_mask
from src.etl.schema import classify_aqi


@pytest.mark.parametrize("value,expected", [
    (0, "Good"), (50, "Good"), (50.5, "Satisfactory"), (100, "Satisfactory"),
    (100.4, "Moderate"), (200, "Moderate"), (200.7, "Poor"), (300, "Poor"),
    (300.5, "Very Poor"), (400, "Very Poor"), (400.5, "Severe"), (2049, "Severe"),
])
def test_classify_aqi_cpcb_boundaries_have_no_gaps(value, expected):
    assert classify_aqi(value) == expected


@pytest.mark.parametrize("value", [None, np.nan, -1, "abc"])
def test_classify_aqi_invalid_returns_none(value):
    assert classify_aqi(value) is None


def test_validate_ranges_nulls_and_counts_violations():
    df = pd.DataFrame({"PM2.5": [50.0, -5.0, 1500.0, 120.0], "CO": [1.2, 500.0, 0.5, -1.0]})
    cleaned, violations = validate_and_filter_ranges(df)
    assert cleaned["PM2.5"].isna().tolist() == [False, True, True, False]
    assert violations == {"PM2.5": 2, "CO": 2}


def test_validate_ranges_never_zero_fills():
    df = pd.DataFrame({"PM2.5": [np.nan, -3.0]})
    cleaned, _ = validate_and_filter_ranges(df)
    assert cleaned["PM2.5"].isna().all()


def _raw_city_day():
    return pd.DataFrame({
        "City": ["Delhi", "Delhi", "Mumbai", " ", "Delhi"],
        "Date": ["2020-01-01", "2020-01-01", "2020-01-01", "2020-01-02", "not-a-date"],
        "PM2.5": [150.0, 160.0, "n/a", 10.0, 1.0],
        "AQI": [320.0, 330.0, 90.0, 40.0, 50.0],
        "AQI_Bucket": ["Very Poor", "Very Poor", "Moderate", "Good", "Good"],
    })


def test_clean_observations_dedupes_on_natural_key_keep_last():
    clean, log = clean_observations(_raw_city_day(), "city_day", "city_day.csv")
    assert log["duplicates_removed"] == 1
    delhi = clean[clean["City"] == "Delhi"].iloc[0]
    assert delhi["PM2.5"] == 160.0
    assert delhi["source_line"] == 3          # header is line 1, kept row is line 3


def test_clean_observations_drops_and_counts_bad_rows():
    clean, log = clean_observations(_raw_city_day(), "city_day", "city_day.csv")
    assert log["dropped_empty_entity"] == 1
    assert log["dropped_invalid_timestamp"] == 1
    assert log["non_numeric_values"] == {"PM2.5": 1}
    assert len(clean) == 2 and log["output_rows"] == 2


def test_clean_observations_keeps_source_bucket_and_counts_mismatch():
    clean, log = clean_observations(_raw_city_day(), "city_day", "city_day.csv")
    mumbai = clean[clean["City"] == "Mumbai"].iloc[0]
    assert mumbai["AQI_Bucket"] == "Moderate"          # source value preserved
    assert mumbai["AQI_Category"] == "Satisfactory"    # derived from AQI=90
    assert log["aqi_bucket_mismatches"] == 1


def test_clean_hourly_parses_ist_timestamps_and_hour():
    df = pd.DataFrame({"City": ["Delhi"], "Datetime": ["2020-06-30 13:00:00"], "AQI": [120]})
    clean, _ = clean_observations(df, "city_hour", "city_hour.csv")
    assert clean.loc[0, "Datetime"] == pd.Timestamp("2020-06-30 13:00:00")
    assert clean.loc[0, "Datetime"].tzinfo is None    # stored naive, documented as IST
    assert clean.loc[0, "Hour"] == 13


def test_missing_required_column_raises_schema_error():
    with pytest.raises(SchemaError):
        clean_observations(pd.DataFrame({"City": ["Delhi"], "PM2.5": [1.0]}), "city_day", "x.csv")


def test_missing_optional_measure_columns_are_reported():
    df = pd.DataFrame({"City": ["Delhi"], "Date": ["2020-01-01"], "AQI": [100]})
    _, log = clean_observations(df, "city_day", "x.csv")
    assert "PM2.5" in log["missing_columns"]


def test_stations_blank_status_is_not_fabricated():
    df = pd.DataFrame({"﻿StationId": ["AP001", "AP002", "AP002"],
                       "City": ["Amaravati", "Rajahmundry", "Rajahmundry"],
                       "Status": ["Active", None, None]})
    clean, log = clean_stations_metadata(df)
    assert list(clean["Status"]) == ["Active", "Unknown"]
    assert log["duplicates_removed"] == 1


def test_completeness_formula():
    df = pd.DataFrame({"a": [1, None], "b": [1, 1]})
    assert completeness(df, ["a", "b"]) == pytest.approx(0.75)
    assert completeness(df, ["zzz"]) is None


def test_duplicate_mask_marks_all_but_last(tmp_path):
    p = tmp_path / "x.csv"
    p.write_text("StationId,Datetime,AQI\nA,2020-01-01 01:00:00,1\nA,2020-01-01 01:00:00,2\n"
                 "B,2020-01-01 01:00:00,3\n", encoding="utf-8")
    assert duplicate_mask(p, ("StationId", "Datetime")).tolist() == [True, False, False]


def test_inspect_file_distinguishes_missing_empty_and_ok(tmp_path):
    assert inspect_dataset.inspect_file(tmp_path / "nope.csv", "city_day")["status"] == "MISSING"
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    assert inspect_dataset.inspect_file(empty, "city_day")["status"] == "EMPTY"
    header = tmp_path / "header.csv"
    header.write_text("City,Date,AQI\n", encoding="utf-8")
    assert inspect_dataset.inspect_file(header, "city_day")["status"] == "EMPTY"
    ok = tmp_path / "ok.csv"
    ok.write_text("City,Date,AQI\nDelhi,2020-01-01,100\nDelhi,2020-01-01,110\nPune,2020-01-02,\n",
                  encoding="utf-8")
    info = inspect_dataset.inspect_file(ok, "city_day")
    assert info["status"] == "OK"
    assert info["rows"] == 3
    assert info["duplicate_keys"] == 1
    assert info["missing_counts"]["AQI"] == 1
    assert info["time_min"] == "2020-01-01" and info["time_max"] == "2020-01-02"
    assert info["has_coordinates"] is False
    json.dumps(info)  # must be serialisable
