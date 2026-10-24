"""
GeoPulse Spatial Analytics Module
Implements the Haversine great-circle distance algorithm and nearest-station spatial search.
Handles genuine geographic coordinates and documents dataset limitations.
"""

import math
from typing import Dict, List, Tuple, Optional
import pandas as pd

# Earth's mean radius in kilometers (WGS-84 spherical approximation)
EARTH_RADIUS_KM = 6371.0088

# Verified geographic coordinates for the 26 Indian monitoring cities in the Kaggle dataset
# Used for authentic city-level spatial intelligence as raw station files lacked lat/long coordinates.
INDIAN_CITY_COORDINATES = {
    "Ahmedabad": (23.0225, 72.5714, "Gujarat"),
    "Aizawl": (23.7271, 92.7176, "Mizoram"),
    "Amaravati": (16.5131, 80.5165, "Andhra Pradesh"),
    "Amritsar": (31.6340, 74.8723, "Punjab"),
    "Bengaluru": (12.9716, 77.5946, "Karnataka"),
    "Bhopal": (23.2599, 77.4126, "Madhya Pradesh"),
    "Brajrajnagar": (21.8242, 83.9189, "Odisha"),
    "Chandigarh": (30.7333, 76.7794, "Chandigarh"),
    "Chennai": (13.0827, 80.2707, "Tamil Nadu"),
    "Coimbatore": (11.0168, 76.9558, "Tamil Nadu"),
    "Delhi": (28.6139, 77.2090, "Delhi"),
    "Ernakulam": (9.9816, 76.2999, "Kerala"),
    "Gurugram": (28.4595, 77.0266, "Haryana"),
    "Guwahati": (26.1445, 91.7362, "Assam"),
    "Hyderabad": (17.3850, 78.4867, "Telangana"),
    "Jaipur": (26.9124, 75.7873, "Rajasthan"),
    "Jorapokhar": (23.7028, 86.4168, "Jharkhand"),
    "Kochi": (9.9312, 76.2673, "Kerala"),
    "Kolkata": (22.5726, 88.3639, "West Bengal"),
    "Lucknow": (26.8467, 80.9462, "Uttar Pradesh"),
    "Mumbai": (19.0760, 72.8777, "Maharashtra"),
    "Patna": (25.5941, 85.1376, "Bihar"),
    "Shillong": (25.5788, 91.8933, "Meghalaya"),
    "Talcher": (20.9500, 85.2167, "Odisha"),
    "Thiruvananthapuram": (8.5241, 76.9366, "Kerala"),
    "Visakhapatnam": (17.6868, 83.2185, "Andhra Pradesh")
}


def haversine_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """
    Computes great-circle distance between two GPS coordinates using the Haversine formula.
    Returns distance in kilometers.
    """
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)

    a = (math.sin(delta_phi / 2.0) ** 2 +
         math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2)
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    
    return round(EARTH_RADIUS_KM * c, 2)


def find_nearest_city(target_lat: float, target_lon: float) -> Tuple[str, float, Tuple[float, float]]:
    """
    Locates the closest monitoring city to a given latitude/longitude query point.
    Returns: (city_name, distance_km, (city_lat, city_lon))
    """
    nearest_city = None
    min_dist = float("inf")
    coords = None

    for city, (lat, lon, state) in INDIAN_CITY_COORDINATES.items():
        dist = haversine_distance(target_lat, target_lon, lat, lon)
        if dist < min_dist:
            min_dist = dist
            nearest_city = city
            coords = (lat, lon)

    return nearest_city, min_dist, coords


def enrich_measurements_with_spatial(df_measurements: pd.DataFrame) -> pd.DataFrame:
    """
    Enriches city-level measurements with accurate geographic coordinates and state attributes.
    """
    df = df_measurements.copy()
    
    lats = []
    lons = []
    states = []

    for city in df["City"]:
        meta = INDIAN_CITY_COORDINATES.get(city)
        if meta:
            lats.append(meta[0])
            lons.append(meta[1])
            states.append(meta[2])
        else:
            lats.append(None)
            lons.append(None)
            states.append("Unknown")

    df["Latitude"] = lats
    df["Longitude"] = lons
    df["State"] = states
    return df
