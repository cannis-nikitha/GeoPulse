"""API behaviour tests (FastAPI TestClient against the real PostGIS database; skipped if unavailable)."""

import warnings

import pytest

warnings.filterwarnings("ignore", category=DeprecationWarning)
from fastapi.testclient import TestClient  # noqa: E402

from src.api.main import app  # noqa: E402

try:
    from src.db.conn import fetch_one
    _db = fetch_one("SELECT count(*) AS n FROM incidents")["n"] > 0
except Exception:
    _db = False

client = TestClient(app)
needs_db = pytest.mark.skipif(not _db, reason="PostGIS not reachable or not loaded")
Y2023 = "date_from=2023-01-01&date_to=2023-12-31"


def test_health_and_openapi():
    assert client.get("/health").json()["status"] == "ok"
    spec = client.get("/openapi.json").json()
    assert "/api/v1/incidents/radius" in spec["paths"] and "/api/v1/facilities/nearby" in spec["paths"]


def test_validation_errors_use_standard_body():
    r = client.get("/api/v1/incidents/counts?severity=catastrophic")
    assert r.status_code == 422 and r.json()["error"]["code"] in ("invalid_query", "validation_error")
    r = client.get("/api/v1/incidents/radius?lat=40.7&lon=-73.9&radius_m=0")
    assert r.status_code == 422 and "error" in r.json()


def test_reversed_dates_rejected():
    r = client.get("/api/v1/incidents/counts?date_from=2023-05-01&date_to=2023-01-01")
    assert r.status_code == 422


@needs_db
def test_radius_pagination_and_meta():
    a = client.get(f"/api/v1/incidents/radius?lat=40.758&lon=-73.9855&radius_m=500&{Y2023}&limit=5").json()
    b = client.get(f"/api/v1/incidents/radius?lat=40.758&lon=-73.9855&radius_m=500&{Y2023}&limit=5&offset=5").json()
    assert a["data"]["total"] == b["data"]["total"] > 10
    ids_a = {x["incident_id"] for x in a["data"]["items"]}
    assert ids_a.isdisjoint({x["incident_id"] for x in b["data"]["items"]})
    assert a["meta"]["data_origin"] == "REAL" and a["meta"]["filters"]["date_from"] == "2023-01-01"


@needs_db
def test_polygon_endpoint_and_invalid_polygon():
    poly = {"type": "Polygon", "coordinates": [[[-73.99, 40.75], [-73.97, 40.75], [-73.97, 40.77],
                                                 [-73.99, 40.77], [-73.99, 40.75]]]}
    r = client.post("/api/v1/incidents/polygon/summary", json={"polygon": poly, "date_from": "2023-01-01",
                                                                 "date_to": "2023-12-31"})
    assert r.status_code == 200 and r.json()["data"]["incidents"] > 0
    bad = client.post("/api/v1/incidents/polygon", json={"polygon": {"type": "Point", "coordinates": [0, 0]}})
    assert bad.status_code == 422


@needs_db
def test_csv_export():
    r = client.get(f"/api/v1/incidents/by-area?area_type=borough&{Y2023}&format=csv")
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/csv")
    assert r.text.splitlines()[0].startswith("area_id,name,borough")


@needs_db
def test_facilities_labels_straight_line():
    r = client.get("/api/v1/facilities/nearby?lat=40.758&lon=-73.9855&k=3").json()
    assert len(r["data"]) == 3 and any("straight_line_m" in n for n in r["meta"]["notes"])


@needs_db
def test_area_not_found_is_404():
    r = client.get("/api/v1/areas/NTA-ZZ9999")
    assert r.status_code == 404 and r.json()["error"]["code"] == "not_found"


@needs_db
def test_quality_endpoints():
    m = client.get("/api/v1/quality/metrics").json()["data"]
    assert any(t["table_name"] == "incidents" for t in m["tables"])
    rec = client.get("/api/v1/quality/records?zone=review&table=incidents&limit=3").json()["data"]
    assert rec["total"] > 0 and len(rec["items"]) == 3
