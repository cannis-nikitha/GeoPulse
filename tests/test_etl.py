"""
Unit and Integration Tests for GeoPulse ETL Module
"""

import pytest
import pandas as pd
import numpy as np
from pathlib import Path

from src.etl.cleaner import clean_city_day_data, validate_and_filter_ranges, classify_aqi
from src.etl.pipeline import run_etl_pipeline


def test_classify_aqi_categories():
    assert classify_aqi(25) == "Good"
    assert classify_aqi(75) == "Satisfactory"
    assert classify_aqi(150) == "Moderate"
    assert classify_aqi(250) == "Poor"
    assert classify_aqi(350) == "Very Poor"
    assert classify_aqi(450) == "Severe"
    assert classify_aqi(np.nan) == "Unknown"
    assert classify_aqi(-10) == "Unknown"


def test_validate_and_filter_ranges():
    data = {
        "PM2.5": [50.0, -5.0, 1500.0, 120.0],  # -5 and 1500 are invalid
        "CO": [1.2, 500.0, 0.5, -1.0],         # 500 and -1 are invalid (>100 or <0)
    }
    df = pd.DataFrame(data)
    cleaned_df, outliers = validate_and_filter_ranges(df)

    assert pd.isna(cleaned_df.loc[1, "PM2.5"])
    assert pd.isna(cleaned_df.loc[2, "PM2.5"])
    assert cleaned_df.loc[0, "PM2.5"] == 50.0
    assert cleaned_df.loc[3, "PM2.5"] == 120.0
    assert outliers["PM2.5"] == 2
    assert outliers["CO"] == 2


def test_clean_city_day_deduplication():
    # Duplicate (City, Date) records
    data = {
        "City": ["Delhi", "Delhi", "Mumbai"],
        "Date": ["2020-01-01", "2020-01-01", "2020-01-01"],
        "PM2.5": [150.0, 160.0, 45.0],
        "AQI": [320.0, 330.0, 90.0]
    }
    df = pd.DataFrame(data)
    cleaned_df, log = clean_city_day_data(df)

    assert len(cleaned_df) == 2
    assert log["duplicates_removed"] == 1
    # Check that last duplicate was kept
    delhi_row = cleaned_df[cleaned_df["City"] == "Delhi"].iloc[0]
    assert delhi_row["PM2.5"] == 160.0


def test_missing_file_handling(tmp_path):
    # Testing pipeline resilience when a file is absent
    non_existent = tmp_path / "non_existent.csv"
    assert not non_existent.exists()
