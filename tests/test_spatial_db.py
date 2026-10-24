"""
Spatial query tests against the real PostGIS database (docker compose --profile core).
Skipped automatically when the database is not reachable or not loaded.
"""

from datetime import date

import pytest

from src.analytics import spatial as s

try:
    from src.db.conn import fetch_one
    _loaded = fetch_one("SELECT count(*) AS n FROM incidents")["n"] > 0
except Exception:  # database down or not migrated
    _loaded = False

pytestmark = pytest.mark.skipif(not _loaded, reason="PostGIS not reachable or not loaded")
F2023 = s.IncidentFilter(date_from=date(2023, 1, 1), date_to=date(2023, 12, 31))
TIMES_SQUARE = (40.7580, -73.9855)


def test_radius_results_are_within_radius_and_sorted():
    r = s.incidents_in_radius(*TIMES_SQUARE, 400, F2023, limit=50)
    d = [float(x["distance_m"]) for x in r["items"]]
    assert r["total"] > 0 and all(x <= 400 for x in d) and d == sorted(d)


def test_bbox_points_inside_box():
    r = s.incidents_in_bbox(-74.00, 40.70, -73.98, 40.72, F2023, limit=200)
    assert all(-74.00 <= x["lon"] <= -73.98 and 40.70 <= x["lat"] <= 40.72 for x in r["items"])


def test_polygon_query_matches_bbox_for_rectangle():
    poly = {"type": "Polygon", "coordinates": [[[-74.0, 40.70], [-73.98, 40.70], [-73.98, 40.72],
                                                 [-74.0, 40.72], [-74.0, 40.70]]]}
    a = s.incidents_in_polygon(poly, F2023, limit=1)["total"]
    b = s.incidents_in_bbox(-74.00, 40.70, -73.98, 40.72, F2023, limit=1)["total"]
    assert abs(a - b) <= 5     # only boundary points can differ (ST_Within vs bbox &&)


def test_invalid_polygon_rejected():
    bowtie = {"type": "Polygon", "coordinates": [[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]]}
    with pytest.raises(s.QueryError, match="invalid polygon"):
        s.incidents_in_polygon(bowtie, F2023)


def test_area_counts_sum_close_to_total():
    boroughs = s.counts_by_area("borough", F2023)
    assert {b["name"] for b in boroughs} == {"Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"}
    total = fetch_one("SELECT count(*) AS n FROM incidents WHERE occurred_at_local >= '2023-01-01' "
                      "AND occurred_at_local < '2024-01-01'")["n"]
    assert 0.98 * total <= sum(b["incidents"] for b in boroughs) <= total


def test_nearest_facilities_ordered_and_typed():
    rows = s.nearest_facilities(*TIMES_SQUARE, k=5, types=["hospital"])
    d = [float(r["straight_line_m"]) for r in rows]
    assert d == sorted(d) and all(r["facility_type"] == "hospital" for r in rows)


def test_hotspots_z_scores_descending_counts():
    h = s.hotspots(F2023, cell_m=500, top=10)
    counts = [x["incidents"] for x in h["items"]]
    assert counts == sorted(counts, reverse=True) and h["items"][0]["z_score"] > 2


def test_filter_validation():
    with pytest.raises(s.QueryError):
        s.IncidentFilter(severity=["catastrophic"]).validate()
    with pytest.raises(s.QueryError):
        s.incidents_in_radius(*TIMES_SQUARE, 999_999, F2023)


def test_spatial_index_is_used_for_radius_query():
    from src.db.conn import fetch_all

    plan = "\n".join(r["QUERY PLAN"] for r in fetch_all(
        "EXPLAIN SELECT incident_id FROM incidents i WHERE ST_DWithin(i.geom::geography, "
        "ST_SetSRID(ST_MakePoint(-73.9855, 40.758), 4326)::geography, 300)"))
    assert "gx_incidents_geog" in plan
