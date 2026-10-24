"""
Unit Tests for GeoPulse Spatial Module and Haversine Distance
"""

import pytest
import pandas as pd
from src.spatial.haversine import haversine_distance, find_nearest_city, enrich_measurements_with_spatial, INDIAN_CITY_COORDINATES


def test_haversine_distance_known_points():
    # Distance between Delhi (28.6139, 77.2090) and Mumbai (19.0760, 72.8777)
    # Geodesic ground truth distance is approximately 1,148 to 1,155 km
    dist = haversine_distance(28.6139, 77.2090, 19.0760, 72.8777)
    assert 1140.0 < dist < 1160.0


def test_haversine_zero_distance():
    # Same point should yield 0.0 distance
    dist = haversine_distance(28.6139, 77.2090, 28.6139, 77.2090)
    assert dist == 0.0


def test_find_nearest_city():
    # Coordinates for Noida (near Delhi)
    noida_lat, noida_lon = 28.5355, 77.3910
    nearest, dist, coords = find_nearest_city(noida_lat, noida_lon)
    
    assert nearest == "Delhi"
    assert dist < 30.0  # Under 30 km from Delhi center


def test_enrich_measurements_with_spatial():
    df = pd.DataFrame({"City": ["Delhi", "Bengaluru", "NonExistentCity"]})
    enriched = enrich_measurements_with_spatial(df)

    assert "Latitude" in enriched.columns
    assert "Longitude" in enriched.columns
    assert enriched.loc[0, "Latitude"] == INDIAN_CITY_COORDINATES["Delhi"][0]
    assert enriched.loc[1, "State"] == "Karnataka"
    assert pd.isna(enriched.loc[2, "Latitude"])
