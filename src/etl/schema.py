"""
GeoPulse data dictionary: single source of truth for pollutant columns, units,
plausibility ranges and the CPCB AQI classification used across ETL, Spark,
streaming, storage and the dashboard.
"""

from __future__ import annotations

import math

# Pollutant columns present in the CPCB Kaggle observation files, with units.
# CO is reported in mg/m3; every other pollutant in ug/m3.
POLLUTANTS: dict[str, str] = {
    "PM2.5": "µg/m³",
    "PM10": "µg/m³",
    "NO": "µg/m³",
    "NO2": "µg/m³",
    "NOx": "ppb",
    "NH3": "µg/m³",
    "CO": "mg/m³",
    "SO2": "µg/m³",
    "O3": "µg/m³",
    "Benzene": "µg/m³",
    "Toluene": "µg/m³",
    "Xylene": "µg/m³",
}
CORE_POLLUTANTS = ["PM2.5", "PM10", "NO2", "SO2", "CO", "O3"]
MEASURE_COLUMNS = list(POLLUTANTS) + ["AQI"]

# Physical plausibility limits (inclusive). Values outside are treated as sensor
# faults: they are set to null and counted, never replaced with zero.
VALID_RANGES: dict[str, tuple[float, float]] = {
    "PM2.5": (0.0, 1000.0),
    "PM10": (0.0, 1500.0),
    "NO": (0.0, 1000.0),
    "NO2": (0.0, 1000.0),
    "NOx": (0.0, 1000.0),
    "NH3": (0.0, 1000.0),
    "CO": (0.0, 100.0),
    "SO2": (0.0, 1000.0),
    "O3": (0.0, 1000.0),
    "Benzene": (0.0, 500.0),
    "Toluene": (0.0, 1000.0),
    "Xylene": (0.0, 500.0),
    # AQI is an index, not a physical quantity: only negatives are invalid.
    # Values above the 500 CPCB scale ceiling are kept but flagged.
    "AQI": (0.0, math.inf),
}
CPCB_AQI_SCALE_MAX = 500

# CPCB National AQI categories. Upper bounds are inclusive and continuous so that
# fractional values (e.g. 50.5) fall into the next category rather than a gap.
AQI_CATEGORIES: list[tuple[float, str, str]] = [
    (50, "Good", "#4ADE80"),
    (100, "Satisfactory", "#A3E635"),
    (200, "Moderate", "#FACC15"),
    (300, "Poor", "#FB923C"),
    (400, "Very Poor", "#F87171"),
    (math.inf, "Severe", "#B91C1C"),
]
AQI_CATEGORY_ORDER = [name for _, name, _ in AQI_CATEGORIES]
AQI_CATEGORY_COLORS = {name: color for _, name, color in AQI_CATEGORIES}
AQI_CATEGORY_RANGES = {
    "Good": "0–50", "Satisfactory": "51–100", "Moderate": "101–200",
    "Poor": "201–300", "Very Poor": "301–400", "Severe": "401+",
}


def classify_aqi(value) -> str | None:
    """Map a numeric AQI to its CPCB category. Returns None for missing/invalid."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(v) or v < 0:
        return None
    for upper, name, _ in AQI_CATEGORIES:
        if v <= upper:
            return name
    return "Severe"  # unreachable; inf upper bound


# Natural keys used for duplicate detection, per source granularity.
ENTITY_KEYS = {
    "city_day": ("City", "Date"),
    "city_hour": ("City", "Datetime"),
    "station_day": ("StationId", "Date"),
    "station_hour": ("StationId", "Datetime"),
}
