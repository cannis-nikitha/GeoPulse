"""
GeoPulse spatial analytics: Haversine distances, coordinate validation and the
loaders for the two (and only two) legitimate coordinate sources:

1. City reference points  - data/reference/city_reference_points.csv, built from
   the GeoNames gazetteer (CC BY 4.0) by src/spatial/build_city_reference.py.
   These locate a CITY, not a monitoring station.
2. Station coordinates    - optional user-supplied data/raw/station_coordinates.csv
   (StationId, Latitude, Longitude, Source). Joined to stations.csv strictly on
   StationId. Without this file, no station is ever placed on the map.

Coordinates are never generated, randomised or guessed.
"""

from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import pandas as pd

from src import config

EARTH_RADIUS_KM = 6371.0088          # IUGG mean Earth radius
# Generous bounding box for India incl. islands; used to flag implausible points.
INDIA_BOUNDS = {"lat": (6.0, 37.6), "lon": (68.0, 97.6)}
STATION_COORD_COLUMNS = ["StationId", "Latitude", "Longitude", "Source"]


def haversine_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in km between two WGS-84 points (spherical Earth)."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlmb / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def haversine_vector(lat: float, lon: float, lats, lons) -> np.ndarray:
    """Distances (km) from one point to arrays of points."""
    lat_r, lon_r = np.radians(lat), np.radians(lon)
    lats_r, lons_r = np.radians(np.asarray(lats, float)), np.radians(np.asarray(lons, float))
    a = (np.sin((lats_r - lat_r) / 2) ** 2
         + np.cos(lat_r) * np.cos(lats_r) * np.sin((lons_r - lon_r) / 2) ** 2)
    return 2 * EARTH_RADIUS_KM * np.arcsin(np.minimum(1.0, np.sqrt(a)))


def is_valid_coordinate(lat, lon) -> bool:
    """True if lat/lon are finite numbers inside the WGS-84 domain."""
    try:
        lat, lon = float(lat), float(lon)
    except (TypeError, ValueError):
        return False
    return (math.isfinite(lat) and math.isfinite(lon)
            and -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0)


def in_india(lat: float, lon: float) -> bool:
    return (INDIA_BOUNDS["lat"][0] <= lat <= INDIA_BOUNDS["lat"][1]
            and INDIA_BOUNDS["lon"][0] <= lon <= INDIA_BOUNDS["lon"][1])


def validate_coordinate_frame(df: pd.DataFrame, id_col: str) -> tuple[pd.DataFrame, dict]:
    """Keep rows with valid, in-India, non-duplicated coordinates. Returns (valid, report)."""
    report = {"input_rows": int(len(df)), "invalid": [], "outside_india": [], "duplicate_ids": []}
    if df.empty:
        return df, report
    lat = pd.to_numeric(df["Latitude"], errors="coerce")
    lon = pd.to_numeric(df["Longitude"], errors="coerce")
    valid = pd.Series([is_valid_coordinate(a, b) for a, b in zip(lat, lon)], index=df.index)
    india = pd.Series([bool(v) and in_india(a, b) for v, a, b in zip(valid, lat, lon)], index=df.index)
    dup = df[id_col].duplicated(keep=False)
    report["invalid"] = df.loc[~valid, id_col].astype(str).tolist()
    report["outside_india"] = df.loc[valid & ~india, id_col].astype(str).tolist()
    report["duplicate_ids"] = sorted(set(df.loc[dup, id_col].astype(str)))
    out = df.loc[valid & india & ~dup].copy()
    out["Latitude"], out["Longitude"] = lat[out.index], lon[out.index]
    report["valid_rows"] = int(len(out))
    return out, report


def load_city_reference(path: Path | None = None) -> tuple[pd.DataFrame, dict]:
    path = path or config.CITY_REFERENCE_FILE
    if not path.exists():
        return pd.DataFrame(columns=["City", "Latitude", "Longitude"]), {"status": "MISSING",
                                                                         "path": config.rel(path)}
    df = pd.read_csv(path)
    valid, rep = validate_coordinate_frame(df, "City")
    rep.update(status="OK", path=config.rel(path))
    return valid, rep


def load_station_coordinates(stations: pd.DataFrame, path: Path | None = None) -> tuple[pd.DataFrame, dict]:
    """
    Load the optional genuine station coordinate file and join it to station
    metadata on StationId only. Returns (joined_valid_rows, report).
    """
    path = path or config.STATION_COORDINATES_FILE
    if not path.exists():
        return pd.DataFrame(), {"status": "NOT_PROVIDED", "path": config.rel(path)}
    df = pd.read_csv(path, encoding="utf-8-sig")
    df.columns = [c.strip() for c in df.columns]
    missing = [c for c in STATION_COORD_COLUMNS if c not in df.columns]
    if missing:
        return pd.DataFrame(), {"status": "INVALID", "path": config.rel(path),
                                "error": f"missing column(s) {missing}"}
    df["StationId"] = df["StationId"].astype(str).str.strip()
    valid, rep = validate_coordinate_frame(df, "StationId")
    known = set(stations["StationId"].astype(str))
    rep["unknown_station_ids"] = sorted(set(valid["StationId"]) - known)
    joined = valid[valid["StationId"].isin(known)].merge(
        stations.drop(columns=[c for c in ("Latitude", "Longitude") if c in stations]),
        on="StationId", how="inner", validate="one_to_one")
    rep.update(status="OK" if len(joined) else "NO_MATCHES", path=config.rel(path),
               matched_stations=int(len(joined)))
    return joined, rep


def nearest(lat: float, lon: float, points: pd.DataFrame, k: int = 5) -> pd.DataFrame:
    """k nearest points (must have Latitude/Longitude) with a distance_km column."""
    if points.empty:
        return points.assign(distance_km=pd.Series(dtype=float))
    out = points.copy()
    out["distance_km"] = haversine_vector(lat, lon, out["Latitude"], out["Longitude"]).round(1)
    return out.nsmallest(k, "distance_km").reset_index(drop=True)
