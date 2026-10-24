"""Tests for Haversine distances, coordinate validation and coordinate loaders."""

import math

import pandas as pd
import pytest

from src.spatial.haversine import (
    haversine_distance, haversine_vector, is_valid_coordinate, load_city_reference,
    load_station_coordinates, nearest, validate_coordinate_frame,
)


def test_haversine_known_distance_delhi_mumbai():
    # Delhi (28.6139, 77.2090) -> Mumbai (19.0760, 72.8777): ~1,153 km great-circle
    assert haversine_distance(28.6139, 77.2090, 19.0760, 72.8777) == pytest.approx(1153, abs=5)


def test_haversine_zero_and_symmetry():
    assert haversine_distance(10, 20, 10, 20) == 0
    a = haversine_distance(12.97, 77.59, 13.08, 80.27)
    b = haversine_distance(13.08, 80.27, 12.97, 77.59)
    assert a == pytest.approx(b)


def test_haversine_quarter_meridian():
    # Equator to pole = pi/2 * R
    assert haversine_distance(0, 0, 90, 0) == pytest.approx(math.pi / 2 * 6371.0088, rel=1e-9)


def test_haversine_vector_matches_scalar():
    lats, lons = [19.0760, 12.9716], [72.8777, 77.5946]
    vec = haversine_vector(28.6139, 77.2090, lats, lons)
    for v, la, lo in zip(vec, lats, lons):
        assert v == pytest.approx(haversine_distance(28.6139, 77.2090, la, lo))


@pytest.mark.parametrize("lat,lon,ok", [
    (28.6, 77.2, True), (-90, 180, True), (91, 0, False), (0, -181, False),
    (float("nan"), 0, False), ("x", 1, False), (None, 1, False),
])
def test_is_valid_coordinate(lat, lon, ok):
    assert is_valid_coordinate(lat, lon) is ok


def test_validate_coordinate_frame_flags_bad_rows():
    df = pd.DataFrame({"StationId": ["A", "B", "C", "D", "D"],
                       "Latitude": [28.6, 95.0, 51.5, 19.0, 19.1],
                       "Longitude": [77.2, 77.0, -0.12, 72.8, 72.9]})
    valid, rep = validate_coordinate_frame(df, "StationId")
    assert valid["StationId"].tolist() == ["A"]
    assert rep["invalid"] == ["B"]
    assert rep["outside_india"] == ["C"]       # London is valid WGS-84 but not in India
    assert rep["duplicate_ids"] == ["D"]


def test_station_coordinates_not_provided(tmp_path):
    stations = pd.DataFrame({"StationId": ["DL001"]})
    joined, rep = load_station_coordinates(stations, tmp_path / "absent.csv")
    assert joined.empty and rep["status"] == "NOT_PROVIDED"


def test_station_coordinates_join_only_on_known_ids(tmp_path):
    p = tmp_path / "coords.csv"
    p.write_text("StationId,Latitude,Longitude,Source\nDL001,28.63,77.24,test\nZZ999,20.0,80.0,test\n",
                 encoding="utf-8")
    stations = pd.DataFrame({"StationId": ["DL001", "DL002"], "City": ["Delhi", "Delhi"]})
    joined, rep = load_station_coordinates(stations, p)
    assert joined["StationId"].tolist() == ["DL001"]
    assert rep["unknown_station_ids"] == ["ZZ999"]
    assert rep["matched_stations"] == 1


def test_station_coordinates_missing_columns(tmp_path):
    p = tmp_path / "coords.csv"
    p.write_text("StationId,lat\nDL001,28\n", encoding="utf-8")
    _, rep = load_station_coordinates(pd.DataFrame({"StationId": ["DL001"]}), p)
    assert rep["status"] == "INVALID"


def test_nearest_orders_by_distance():
    pts = pd.DataFrame({"City": ["Mumbai", "Gurugram", "Delhi"],
                        "Latitude": [19.07, 28.46, 28.65], "Longitude": [72.88, 77.03, 77.23]})
    out = nearest(28.5355, 77.3910, pts, k=2)        # Noida
    assert out["City"].tolist() == ["Delhi", "Gurugram"]
    assert out.loc[0, "distance_km"] < 25


def test_city_reference_file_is_valid_if_present():
    ref, rep = load_city_reference()
    if rep["status"] == "MISSING":
        pytest.skip("city reference file not built")
    assert rep["invalid"] == [] and rep["outside_india"] == []
    assert {"geonames_id", "source"} <= set(ref.columns)
