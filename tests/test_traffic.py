"""
Tests for GeoPulse Historical Traffic Intelligence module.
Covers ingestion, diurnal flow analysis, peak-hour detection, time-series forecasting,
and spatial-temporal AQI compatibility validation.
"""

from __future__ import annotations

import pandas as pd
import numpy as np
import pytest

from src.traffic import analytics, aqi_matcher, forecasting, loader, schema


def test_traffic_schema_registry():
    """Verify registry metadata integrity."""
    reg = loader.get_traffic_registry_info()
    assert len(reg) == 2
    ids = [r["id"] for r in reg]
    assert "metro_interstate" in ids
    assert "bangalore_urban" in ids


def test_load_metro_traffic():
    """Verify loading and schema of Metro Interstate traffic dataset."""
    df = loader.load_metro_traffic()
    assert isinstance(df, pd.DataFrame)
    assert not df.empty
    assert "traffic_volume" in df.columns
    assert "date_time" in df.columns
    assert pd.api.types.is_datetime64_any_dtype(df["date_time"])
    assert (df["traffic_volume"] >= 0).all()
    assert len(df) >= 40000


def test_load_bangalore_traffic():
    """Verify loading and schema of Bangalore urban corridor traffic dataset."""
    df = loader.load_bangalore_traffic()
    assert isinstance(df, pd.DataFrame)
    assert not df.empty
    assert "Traffic_Volume" in df.columns
    assert "Date" in df.columns
    assert "Area Name" in df.columns
    assert len(df) >= 8000


def test_peak_hour_detection():
    """Verify AM and PM peak hour identification on historical traffic records."""
    df = loader.load_metro_traffic()
    res = analytics.compute_peak_hours(df)

    assert 6 <= res["am_peak_hour"] <= 10
    assert 15 <= res["pm_peak_hour"] <= 19
    assert 1 <= res["off_peak_hour"] <= 4
    assert res["am_peak_volume"] > res["off_peak_volume"]
    assert res["pm_peak_volume"] > res["off_peak_volume"]
    assert res["surge_ratio"] > 5.0  # PM rush should be significantly higher than 3 AM baseline
    assert res["mean_volume"] > 0
    assert res["max_volume"] > 5000


def test_diurnal_hourly_profile():
    """Verify 24-hour diurnal profile calculations."""
    df = loader.load_metro_traffic()
    profile = analytics.compute_hourly_profile(df)

    assert len(profile) == 24
    assert list(profile["hour"]) == list(range(24))
    assert "weekday_mean" in profile.columns
    assert "weekend_mean" in profile.columns
    assert "p25" in profile.columns
    assert "p75" in profile.columns
    # Commute peak on weekdays should exceed weekend morning
    assert profile.loc[profile["hour"] == 8, "weekday_mean"].values[0] > profile.loc[profile["hour"] == 8, "weekend_mean"].values[0]


def test_day_hour_heatmap_matrix():
    """Verify 7x24 matrix generation for bottleneck intensity."""
    df = loader.load_metro_traffic()
    mat = analytics.compute_day_hour_heatmap(df)

    assert mat.shape == (7, 24)
    assert not mat.isnull().any().any()


def test_daily_trends():
    """Verify daily volume aggregation and moving averages."""
    df = loader.load_metro_traffic()
    daily = analytics.compute_daily_trends(df)

    assert not daily.empty
    assert "rolling_7d" in daily.columns
    assert "rolling_30d" in daily.columns
    assert daily["date"].is_monotonic_increasing


def test_bangalore_corridor_kpis():
    """Verify Bangalore urban zone aggregation."""
    df = loader.load_bangalore_traffic()
    corridors = analytics.compute_bangalore_corridors(df)

    assert not corridors.empty
    assert "Area Name" in corridors.columns
    assert "avg_volume" in corridors.columns
    assert "avg_speed" in corridors.columns
    assert len(corridors) == 8


def test_traffic_forecasting_pipeline():
    """Verify time-series recursive multi-step forecasting."""
    df = loader.load_metro_traffic()
    horizon = 24
    pred_df, metrics = forecasting.train_and_forecast_traffic(df, horizon_hours=horizon)

    assert len(pred_df) == horizon
    assert "actual" in pred_df.columns
    assert "forecast" in pred_df.columns
    assert "baseline_24h" in pred_df.columns
    assert "residual" in pred_df.columns
    assert (pred_df["forecast"] >= 0).all()

    assert metrics["r2"] > 0.80
    assert metrics["mae"] < 600
    assert metrics["horizon_hours"] == horizon


def test_aqi_compatibility_spatial_rejection():
    """Verify that Metro Interstate (USA) is rejected for direct correlation with Indian cities."""
    dummy_aqi = pd.DataFrame({
        "Date": pd.date_range("2016-01-01", "2016-12-31"),
        "AQI": np.random.uniform(50, 200, 366),
    })
    report = aqi_matcher.check_compatibility(
        meta=schema.METRO_INTERSTATE_META,
        aqi_df=dummy_aqi,
        city_name="Delhi",
    )
    assert not report["spatial_match"]
    assert not report["compatible"]
    assert "Mismatched geographic territory" in report["spatial_reason"]

    # Attempting to correlate should be explicitly refused
    cor_res = aqi_matcher.correlate_traffic_with_aqi(
        traffic_df=pd.DataFrame({"date_time": dummy_aqi["Date"], "traffic_volume": 3000}),
        aqi_df=dummy_aqi,
        compatibility_report=report,
    )
    assert cor_res["status"] == "REFUSED"


def test_aqi_compatibility_temporal_rejection():
    """Verify that Bangalore traffic (2022-2023) is rejected for CPCB AQI (2015-2020) due to disjoint eras."""
    cpcb_aqi = pd.DataFrame({
        "Date": pd.date_range("2015-01-01", "2020-07-01"),
        "AQI": np.random.uniform(50, 200, 2009),
    })
    report = aqi_matcher.check_compatibility(
        meta=schema.BANGALORE_TRAFFIC_META,
        aqi_df=cpcb_aqi,
        city_name="Bengaluru",
    )
    assert report["spatial_match"]
    assert not report["temporal_match"]
    assert not report["compatible"]
    assert "Disjoint date ranges" in report["temporal_reason"]


def test_aqi_compatibility_authorized_match():
    """Verify that genuinely matched spatial & temporal records are authorized and correlated."""
    shared_dates = pd.date_range("2022-01-01", "2022-06-30")
    dummy_matched_aqi = pd.DataFrame({
        "Date": shared_dates,
        "City": "Bengaluru",
        "AQI": np.linspace(80, 180, len(shared_dates)),
        "NO2": np.linspace(20, 60, len(shared_dates)),
    })
    dummy_traffic = pd.DataFrame({
        "Date": shared_dates,
        "traffic_volume": np.linspace(2000, 5000, len(shared_dates)),
    })

    report = aqi_matcher.check_compatibility(
        meta=schema.BANGALORE_TRAFFIC_META,
        aqi_df=dummy_matched_aqi,
        city_name="Bengaluru",
    )
    assert report["spatial_match"]
    assert report["temporal_match"]
    assert report["compatible"]

    cor_res = aqi_matcher.correlate_traffic_with_aqi(
        traffic_df=dummy_traffic,
        aqi_df=dummy_matched_aqi,
        compatibility_report=report,
        traffic_val_col="traffic_volume",
        pollutants=["NO2", "AQI"],
    )
    assert cor_res["status"] == "SUCCESS"
    assert "NO2" in cor_res["correlations"]
    assert cor_res["correlations"]["NO2"] > 0.9
