"""
Spatial and temporal data-integrity validator for Traffic and AQI correlation.
Enforces GeoPulse's core standard: Compare traffic with AQI only when locations
and dates can be matched reliably without data fabrication.
"""

from __future__ import annotations

import math
from typing import Any
import pandas as pd
import numpy as np

from src.traffic.schema import TrafficDatasetMeta


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate Great Circle distance between two coordinates in kilometers."""
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def check_compatibility(
    meta: TrafficDatasetMeta,
    aqi_df: pd.DataFrame,
    city_name: str | None = None,
    city_lat: float | None = None,
    city_lon: float | None = None,
    max_distance_km: float = 75.0,
) -> dict[str, Any]:
    """
    Rigorously assess whether traffic observations and AQI observations share both
    verified geographic proximity and overlapping observation dates.
    """
    if aqi_df is None or aqi_df.empty:
        return {
            "compatible": False,
            "spatial_match": False,
            "temporal_match": False,
            "reason": "Air quality dataset is empty or not loaded.",
        }

    # 1. Spatial Validation
    spatial_match = False
    spatial_reason = ""
    dist_km = None

    if meta.country != "India":
        spatial_match = False
        spatial_reason = (
            f"Mismatched geographic territory: Traffic dataset monitor is situated in "
            f"{meta.location_name} ({meta.country}), whereas GeoPulse air quality monitors "
            f"are exclusively situated in India."
        )
    elif city_lat is not None and city_lon is not None:
        dist_km = haversine_km(meta.latitude, meta.longitude, city_lat, city_lon)
        if dist_km <= max_distance_km:
            spatial_match = True
            spatial_reason = (
                f"Spatial proximity confirmed: {meta.location_name} is within "
                f"{dist_km:.1f} km of {city_name} reference coordinates."
            )
        else:
            spatial_match = False
            spatial_reason = (
                f"Spatial separation too large: {meta.location_name} is {dist_km:.1f} km "
                f"from {city_name} (threshold: {max_distance_km} km)."
            )
    elif city_name:
        # Textual match check (e.g. 'Bengaluru' in 'Bengaluru, Karnataka')
        c_norm = city_name.strip().lower()
        loc_norm = meta.location_name.strip().lower()
        if c_norm in loc_norm or loc_norm in c_norm or ("bangalore" in c_norm and "bengaluru" in loc_norm):
            spatial_match = True
            spatial_reason = f"City match confirmed: {city_name} matches {meta.location_name}."
        else:
            spatial_match = False
            spatial_reason = f"City mismatch: Traffic location '{meta.location_name}' does not match AQI city '{city_name}'."
    else:
        spatial_match = False
        spatial_reason = "No target city or coordinates provided for spatial validation."

    # 2. Temporal Validation
    temporal_match = False
    temporal_reason = ""
    date_col = "Date" if "Date" in aqi_df.columns else "date_time" if "date_time" in aqi_df.columns else None

    if date_col is None:
        temporal_match = False
        temporal_reason = "AQI dataset contains no recognized timestamp or Date column."
        overlap_dates = None
    else:
        aqi_min_date = pd.to_datetime(aqi_df[date_col]).min().date()
        aqi_max_date = pd.to_datetime(aqi_df[date_col]).max().date()

        # Parse traffic meta temporal coverage
        parts = meta.temporal_coverage.split(" to ")
        try:
            traf_min_date = pd.to_datetime(parts[0].strip()).date()
            traf_max_date = pd.to_datetime(parts[1].strip()).date()
            overlap_start = max(aqi_min_date, traf_min_date)
            overlap_end = min(aqi_max_date, traf_max_date)

            if overlap_start <= overlap_end:
                temporal_match = True
                overlap_days = (overlap_end - overlap_start).days + 1
                overlap_dates = (overlap_start, overlap_end)
                temporal_reason = (
                    f"Temporal overlap confirmed: {overlap_days:,} overlapping days "
                    f"({overlap_start} → {overlap_end})."
                )
            else:
                temporal_match = False
                overlap_dates = None
                temporal_reason = (
                    f"Disjoint date ranges: Traffic coverage ({traf_min_date} → {traf_max_date}) "
                    f"does not overlap AQI coverage ({aqi_min_date} → {aqi_max_date})."
                )
        except Exception as e:
            temporal_match = False
            overlap_dates = None
            temporal_reason = f"Could not parse date coverage: {e}"

    compatible = spatial_match and temporal_match

    return {
        "compatible": compatible,
        "spatial_match": spatial_match,
        "spatial_reason": spatial_reason,
        "spatial_distance_km": dist_km,
        "temporal_match": temporal_match,
        "temporal_reason": temporal_reason,
        "overlap_dates": overlap_dates,
        "traffic_location": meta.location_name,
        "traffic_coverage": meta.temporal_coverage,
    }


def correlate_traffic_with_aqi(
    traffic_df: pd.DataFrame,
    aqi_df: pd.DataFrame,
    compatibility_report: dict[str, Any],
    traffic_val_col: str = "traffic_volume",
    pollutants: list[str] | None = None,
) -> dict[str, Any]:
    """
    Safely correlate traffic volume with pollutants. Refuses execution if compatibility
    validation is not satisfied, preventing fabricated or spurious merges.
    """
    if not compatibility_report.get("compatible"):
        return {
            "status": "REFUSED",
            "message": "Correlation disengaged: Spatial or temporal compatibility test failed.",
            "report": compatibility_report,
            "correlations": {},
            "merged_df": pd.DataFrame(),
        }

    pollutants = pollutants or ["NO2", "CO", "PM2.5", "PM10", "AQI"]

    t_df = traffic_df.copy()
    a_df = aqi_df.copy()

    # Normalize merge date columns
    t_date_col = "Date" if "Date" in t_df.columns else "date_time" if "date_time" in t_df.columns else None
    a_date_col = "Date" if "Date" in a_df.columns else "date_time" if "date_time" in a_df.columns else None

    if not t_date_col or not a_date_col:
        return {"status": "ERROR", "message": "Date columns missing for merge.", "correlations": {}}

    t_df["_merge_key"] = pd.to_datetime(t_df[t_date_col]).dt.date
    a_df["_merge_key"] = pd.to_datetime(a_df[a_date_col]).dt.date

    # Aggregate daily traffic if multiple rows per day
    daily_traffic = t_df.groupby("_merge_key")[traffic_val_col].mean().reset_index()
    daily_aqi = a_df.groupby("_merge_key")[pollutants].mean().reset_index()

    merged = pd.merge(daily_traffic, daily_aqi, on="_merge_key", how="inner").dropna()

    if len(merged) < 5:
        return {
            "status": "INSUFFICIENT_DATA",
            "message": f"Only {len(merged)} overlapping observation days found after null removal.",
            "correlations": {},
            "merged_df": merged,
        }

    correlations = {}
    for p in pollutants:
        if p in merged.columns:
            r = float(merged[traffic_val_col].corr(merged[p]))
            correlations[p] = round(r, 3)

    return {
        "status": "SUCCESS",
        "message": f"Successfully correlated across {len(merged):,} matched observation days.",
        "sample_count": len(merged),
        "correlations": correlations,
        "merged_df": merged,
    }


def compare_diurnal_patterns(
    traffic_hourly_profile: pd.DataFrame,
    cpcb_city_hour_df: pd.DataFrame,
    city_name: str = "Delhi",
) -> pd.DataFrame:
    """
    Compare normalized diurnal curves (0 to 1 min-max scale) for traffic flow alongside
    vehicular air pollutants (NO2, CO) from historical CPCB monitoring.
    Provides physical insight into rush-hour emissions without fabricating raw matches.
    """
    # 1. Normalize traffic profile
    t_prof = traffic_hourly_profile.copy()
    t_vol = t_prof["mean"]
    t_min, t_max = t_vol.min(), t_vol.max()
    t_norm = (t_vol - t_min) / (t_max - t_min) if t_max > t_min else 0.5

    res = pd.DataFrame({
        "hour": t_prof["hour"],
        "traffic_normalized": t_norm,
        "traffic_raw_mean": t_vol,
    })

    # 2. Extract CPCB hourly pollutant profile for the city
    if cpcb_city_hour_df is not None and not cpcb_city_hour_df.empty:
        c_df = cpcb_city_hour_df[cpcb_city_hour_df["City"] == city_name].copy()
        if not c_df.empty and "Datetime" in c_df.columns:
            c_df["hour"] = pd.to_datetime(c_df["Datetime"]).dt.hour
            hourly_pollutants = c_df.groupby("hour")[["NO2", "CO", "PM2.5"]].mean().reset_index()

            for col in ["NO2", "CO", "PM2.5"]:
                if col in hourly_pollutants.columns:
                    vals = hourly_pollutants[col]
                    vmin, vmax = vals.min(), vals.max()
                    norm_vals = (vals - vmin) / (vmax - vmin) if vmax > vmin else 0.5
                    res[f"{col}_normalized"] = norm_vals
                    res[f"{col}_raw_mean"] = vals

    return res
