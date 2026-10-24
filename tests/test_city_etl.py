"""Tests for smart-city ingestion helpers, the sample generator and the ETL transforms."""

import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from src.etl import city_transforms as ct
from src.ingestion import connectors, generator


# ------------------------------------------------------------------ helpers

def test_standardize_borough_variants():
    s = pd.Series(["STATEN ISLAND", "Staten island", "brooklyn", " Bronx ", "Kings", None, "Atlantis"])
    assert ct.standardize_borough(s).tolist()[:5] == ["Staten Island", "Staten Island", "Brooklyn", "Bronx", "Brooklyn"]
    assert ct.standardize_borough(s).isna().tolist()[5:] == [True, True]


def test_coordinate_issue_reasons():
    lat = pd.Series([40.75, None, 0.0, 95.0, 34.05])
    lon = pd.Series([-73.98, -73.9, 0.0, -73.9, -118.24])
    r = ct.coordinate_issue(lat, lon).tolist()
    assert pd.isna(r[0])
    assert r[1:] == ["missing coordinates", "null-island (0,0) coordinates", "coordinates outside WGS-84 domain",
                     "coordinates outside city envelope"]


def test_localize_flags_dst_transitions():
    local = pd.Series(pd.to_datetime(["2023-03-12 02:30", "2023-11-05 01:30", "2023-06-01 12:00"]))
    utc, issue = ct.localize(local)
    assert issue.tolist() == [True, True, False]          # nonexistent, ambiguous, normal
    assert utc.iloc[2] == pd.Timestamp("2023-06-01 16:00", tz="UTC")   # EDT = UTC-4


def test_classify_first_rule_wins():
    df = pd.DataFrame({"a": [1, 2, 3]})
    out = ct.classify(df, [(df["a"] >= 2, "rejected", "big"), (df["a"] >= 1, "review", "any")])
    assert out["_status"].tolist() == ["review", "rejected", "rejected"]
    assert out["_reason"].tolist() == ["any", "big", "big"]


# ------------------------------------------------------------------ transforms

def test_collision_transform_on_generated_defects(tmp_path: Path):
    rows = generator.generate_incidents(40, datetime(2023, 6, 1), 3, seed=1)
    p = tmp_path / "2023.json"
    p.write_text(json.dumps(rows))
    df, log = ct.transform_collisions(p, "simulated_city_events", "t", "SIMULATED")
    reason = dict(zip(df["collision_id"], df["_reason"]))
    status = dict(zip(df["collision_id"], df["_status"]))
    ids = [r["collision_id"] for r in rows]
    assert status[ids[2]] == "review" and reason[ids[2]] == "null-island (0,0) coordinates"
    assert status[ids[3]] == "review" and reason[ids[3]] == "missing coordinates"
    assert status[ids[4]] == "rejected" and reason[ids[4]] == "unparseable crash date/time"
    assert status[ids[5]] == "review" and reason[ids[5]] == "coordinates outside city envelope"
    assert status[ids[6]] == "rejected" and reason[ids[6]] == "negative casualty count"
    assert (df["_reason"] == "duplicate collision_id").sum() == 1
    assert set(df["data_origin"]) == {"SIMULATED"}
    acc = df[df["_status"] == "accepted"]
    assert acc["occurred_at"].dt.tz is not None and acc["severity"].isin(ct.pd.Series(
        ["property_damage", "injury", "fatal"])).all()


def test_weather_transform_units_and_ranges(tmp_path: Path):
    body = {"latitude": 40.78, "longitude": -73.97, "timezone": "America/New_York", "geopulse_place": "Manhattan",
            "hourly": {"time": ["2023-06-01T00:00", "2023-06-01T01:00", "2023-06-01T01:00"],
                       "temperature_2m": [20.0, 99.0, 21.0], "relative_humidity_2m": [50, 50, 50],
                       "precipitation": [0.0, 1.2, 0.0], "rain": [0, 1.2, 0], "snowfall": [0, 0, 0],
                       "wind_speed_10m": [10, 12, 11], "weather_code": [0, 61, 0]}}
    p = tmp_path / "manhattan.json"
    p.write_text(json.dumps(body))
    df, _ = ct.transform_weather(p, "open_meteo_hourly", "manhattan")
    assert pd.isna(df.loc[1, "temperature_c"])                 # 99 °C nulled, never zero-filled
    assert df["_reason"].tolist()[2] == "duplicate place-hour"


def test_link_daily_transform_converts_units_and_flags_low_coverage(tmp_path: Path):
    rows = [{"link_id": "1", "borough": "Staten island", "day": "2023-06-01T00:00:00.000", "avg_speed_mph": "30",
             "min_speed_mph": "10", "n_valid": "200", "n_invalid": "3"},
            {"link_id": "2", "borough": "Queens", "day": "2023-06-01T00:00:00.000", "avg_speed_mph": "25",
             "min_speed_mph": "20", "n_valid": "5", "n_invalid": "0"}]
    p = tmp_path / "2023-06.json"
    p.write_text(json.dumps(rows))
    df, _ = ct.transform_link_daily(p, "nyc_traffic_speeds_link_daily", "2023-06")
    assert df.loc[0, "avg_speed_kmh"] == pytest.approx(48.28, abs=0.01)
    assert df.loc[0, "borough"] == "Staten Island"
    assert df.loc[1, "_status"] == "review"


def test_epa_transform_converts_no2_and_drops_secondary_poc(tmp_path: Path):
    header = ["State Code", "County Code", "Site Num", "Parameter Code", "POC", "Latitude", "Longitude", "Datum",
              "Parameter Name", "Date Local", "Time Local", "Date GMT", "Time GMT", "Sample Measurement",
              "Units of Measure", "Local Site Name", "Method Code"]
    rows = [["36", "061", "0135", "42602", "1", "40.81", "-73.94", "WGS84", "NO2", "2023-06-01", "08:00",
             "2023-06-01", "12:00", "20", "Parts per billion", "CCNY", "099"],
            ["36", "061", "0135", "42602", "2", "40.81", "-73.94", "WGS84", "NO2", "2023-06-01", "08:00",
             "2023-06-01", "12:00", "21", "Parts per billion", "CCNY", "099"],
            ["36", "061", "0135", "88101", "1", "40.81", "-73.94", "WGS84", "PM2.5", "2023-06-01", "08:00",
             "2023-06-01", "12:00", "-1.5", "Micrograms/cubic meter (LC)", "CCNY", "170"]]
    p = tmp_path / "x.csv"
    pd.DataFrame(rows, columns=header).to_csv(p, index=False)
    df, _ = ct.transform_epa(p, "epa_aqs_hourly", "x")
    no2 = df[(df["parameter"] == "no2") & (df["_status"] == "accepted")].iloc[0]
    assert no2["value_ugm3"] == pytest.approx(37.6)            # 20 ppb × 1.88
    assert (df["_reason"] == "secondary instrument (POC) duplicate for the same hour").sum() == 1
    assert df[df["parameter"] == "pm25"]["_status"].iloc[0] == "review"   # negative reading


def test_links_transform_builds_linestring_and_drops_truncated_points(tmp_path: Path):
    rows = [{"link_id": "9", "link_name": "X", "borough": "Queens", "n": "10",
             "link_points": "40.75,-73.74 40.76,-73.73 40.7"}]
    p = tmp_path / "all.json"
    p.write_text(json.dumps(rows))
    df, _ = ct.transform_links(p, "nyc_traffic_links", "all")
    assert df.loc[0, "geom_wkt"] == "LINESTRING(-73.74 40.75, -73.73 40.76)"


# ------------------------------------------------------------------ ingestion helpers

def test_month_ranges_cover_period():
    months = list(connectors.month_ranges("2019-11-15", "2020-02-01"))
    assert [m[0] for m in months] == ["2019-11", "2019-12", "2020-01", "2020-02"]
    assert months[1][2] == "2019-12-31T23:59:59" and months[3][2] == "2020-02-29T23:59:59"


def test_read_local_records_formats(tmp_path: Path):
    (tmp_path / "a.csv").write_text("x,y\n1,2\n", encoding="utf-8")
    (tmp_path / "a.ndjson").write_text('{"x": 1}\n{"x": 2}\n', encoding="utf-8")
    (tmp_path / "a.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"n": 1}, "geometry": {"type": "Point", "coordinates": [0, 0]}}]}))
    assert connectors.read_local_records(tmp_path / "a.csv") == [{"x": "1", "y": "2"}]
    assert len(connectors.read_local_records(tmp_path / "a.ndjson")) == 2
    assert connectors.read_local_records(tmp_path / "a.geojson")[0]["n"] == 1


def test_http_get_reports_unavailable_source():
    with pytest.raises(connectors.SourceUnavailable):
        connectors.http_get("http://127.0.0.1:1/never", retries=1)


def test_generator_labels_everything_simulated():
    rows = generator.generate_incidents(30, datetime(2023, 1, 1), 2)
    stations = generator.generate_stations(3)
    assert {r["data_origin"] for r in rows + stations + generator.generate_pollution(stations, datetime(2023, 1, 1), 2)
            + generator.generate_weather(datetime(2023, 1, 1), 2)} == {"SIMULATED"}
    assert generator.generate_incidents(30, datetime(2023, 1, 1), 2) == rows       # seeded, reproducible
