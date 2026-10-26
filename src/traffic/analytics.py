"""
Analytical computations for traffic flow, diurnal curves, peak hours, and congestion.
"""

from __future__ import annotations

import pandas as pd
import numpy as np

DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def compute_hourly_profile(df: pd.DataFrame) -> pd.DataFrame:
    """Compute 24-hour diurnal profile with confidence intervals and weekday/weekend split."""
    data = df.copy()
    if "hour" not in data.columns:
        data["hour"] = data["date_time"].dt.hour
    if "dayofweek" not in data.columns:
        data["dayofweek"] = data["date_time"].dt.dayofweek
    data["is_weekend"] = data["dayofweek"].isin([5, 6])

    overall = data.groupby("hour")["traffic_volume"].agg(
        mean="mean",
        median="median",
        p25=lambda x: np.percentile(x, 25),
        p75=lambda x: np.percentile(x, 75),
        p90=lambda x: np.percentile(x, 90),
    ).reset_index()

    weekday = data[~data["is_weekend"]].groupby("hour")["traffic_volume"].mean().rename("weekday_mean")
    weekend = data[data["is_weekend"]].groupby("hour")["traffic_volume"].mean().rename("weekend_mean")

    profile = overall.merge(weekday, on="hour", how="left").merge(weekend, on="hour", how="left")
    return profile


def compute_peak_hours(df: pd.DataFrame) -> dict:
    """Identify morning rush, evening rush, and baseline overnight volume."""
    data = df.copy()
    if "hour" not in data.columns:
        data["hour"] = data["date_time"].dt.hour

    hourly_mean = data.groupby("hour")["traffic_volume"].mean()

    # Morning window (06:00 to 10:00)
    am_window = hourly_mean.loc[6:10]
    am_peak_hour = int(am_window.idxmax())
    am_peak_volume = float(am_window.max())

    # Evening window (15:00 to 19:00)
    pm_window = hourly_mean.loc[15:19]
    pm_peak_hour = int(pm_window.idxmax())
    pm_peak_volume = float(pm_window.max())

    # Overnight baseline (01:00 to 04:00)
    base_window = hourly_mean.loc[1:4]
    off_peak_hour = int(base_window.idxmin())
    off_peak_volume = float(base_window.min())

    # Surge ratio: PM peak compared to off-peak baseline
    surge_ratio = pm_peak_volume / off_peak_volume if off_peak_volume > 0 else 0.0

    # Max volume record
    max_idx = data["traffic_volume"].idxmax()
    max_rec = data.loc[max_idx]

    # Congestion intensity (> 75th percentile of overall traffic)
    p75_threshold = float(np.percentile(data["traffic_volume"].dropna(), 75))
    congested_pct = float((data["traffic_volume"] >= p75_threshold).mean() * 100)

    return {
        "am_peak_hour": am_peak_hour,
        "am_peak_volume": am_peak_volume,
        "pm_peak_hour": pm_peak_hour,
        "pm_peak_volume": pm_peak_volume,
        "off_peak_hour": off_peak_hour,
        "off_peak_volume": off_peak_volume,
        "surge_ratio": surge_ratio,
        "mean_volume": float(data["traffic_volume"].mean()),
        "max_volume": int(max_rec["traffic_volume"]),
        "max_timestamp": str(max_rec["date_time"]),
        "p75_threshold": p75_threshold,
        "congested_pct": congested_pct,
        "total_records": len(data),
    }


def compute_daily_trends(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate volume by date with 7-day and 30-day moving averages."""
    data = df.copy()
    if "date" not in data.columns:
        data["date"] = data["date_time"].dt.date

    daily = data.groupby("date")["traffic_volume"].agg(["mean", "max", "count"]).reset_index()
    daily["date"] = pd.to_datetime(daily["date"])
    daily = daily.sort_values("date").reset_index(drop=True)

    daily["rolling_7d"] = daily["mean"].rolling(7, min_periods=3).mean()
    daily["rolling_30d"] = daily["mean"].rolling(30, min_periods=10).mean()
    return daily


def compute_day_hour_heatmap(df: pd.DataFrame) -> pd.DataFrame:
    """Compute 7x24 matrix (Day of Week vs Hour of Day) of average traffic volume."""
    data = df.copy()
    if "hour" not in data.columns:
        data["hour"] = data["date_time"].dt.hour
    if "dayofweek" not in data.columns:
        data["dayofweek"] = data["date_time"].dt.dayofweek

    matrix = data.pivot_table(index="dayofweek", columns="hour", values="traffic_volume", aggfunc="mean")
    matrix.index = [DAY_NAMES[i] for i in matrix.index]
    return matrix


def compute_weather_impact(df: pd.DataFrame) -> pd.DataFrame:
    """Calculate mean and median traffic volume across weather conditions."""
    if "weather_main" not in df.columns:
        return pd.DataFrame()

    summary = df.groupby("weather_main")["traffic_volume"].agg(
        count="count",
        mean="mean",
        median="median",
        std="std",
    ).reset_index()
    return summary.sort_values("mean", ascending=False).reset_index(drop=True)


def compute_bangalore_corridors(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate Bangalore corridor metrics by Area Name."""
    required = ["Area Name", "Traffic_Volume", "Average Speed", "Congestion Level", "Road Capacity Utilization"]
    if not all(c in df.columns for c in required):
        return pd.DataFrame()

    area_grp = df.groupby("Area Name").agg(
        total_corridors=("Road/Intersection Name", "nunique"),
        avg_volume=("Traffic_Volume", "mean"),
        avg_speed=("Average Speed", "mean"),
        avg_congestion=("Congestion Level", "mean"),
        avg_capacity=("Road Capacity Utilization", "mean"),
        observations=("Traffic_Volume", "count"),
    ).reset_index()

    return area_grp.sort_values("avg_volume", ascending=False).reset_index(drop=True)
