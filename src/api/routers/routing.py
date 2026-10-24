"""Emergency facility and route analysis endpoints."""

from __future__ import annotations

import time
from typing import Literal

import httpx
from fastapi import APIRouter, HTTPException, Query

from src.api.common import envelope, handle_errors
from src.db.conn import fetch_one
from src.facilities import routing

router = APIRouter(prefix="/facilities", tags=["facilities & routing"])
NOTES = ["straight_line_m is great-circle distance; road_travel_min is an OSRM free-flow estimate when available",
         "capabilities are quoted from the NYS DOH / FDNY registers; bed or service availability is not known"]


@router.get("/route-analysis", summary="Rank nearby facilities by road travel time (OSRM) or straight-line distance")
def route_analysis(lat: float = Query(..., examples=[40.758]), lon: float = Query(..., examples=[-73.9855]),
                   k: int = Query(5, ge=1, le=20),
                   types: list[Literal["hospital", "clinic", "firehouse"]] = Query(["hospital"]),
                   radius_m: float = Query(15_000, gt=0, le=50_000)):
    t0 = time.perf_counter()
    with handle_errors():
        res = routing.facility_route_analysis(lat, lon, k, list(types), radius_m)
    return envelope(res, sources=["NYS DOH facilities", "FDNY firehouses", "OpenStreetMap via OSRM (optional)"],
                    t0=t0, notes=NOTES)


@router.get("/for-incident/{incident_id}", summary="Nearest facilities for a recorded incident")
def for_incident(incident_id: str, k: int = Query(5, ge=1, le=20),
                 types: list[Literal["hospital", "clinic", "firehouse"]] = Query(["hospital"])):
    t0 = time.perf_counter()
    with handle_errors():
        inc = fetch_one("""SELECT incident_id, occurred_at_local, severity, borough, ST_Y(geom) AS lat, ST_X(geom) AS lon
                           FROM incidents WHERE incident_id = %s""", (incident_id,))
        if not inc:
            raise HTTPException(404, detail={"code": "not_found", "message": f"incident {incident_id} not found"})
        res = routing.facility_route_analysis(inc["lat"], inc["lon"], k, list(types))
    return envelope({"incident": inc, **res}, sources=["NYPD collisions", "NYS DOH facilities"], t0=t0, notes=NOTES)


@router.get("/route", summary="Road route geometry from a point to a facility (requires OSRM)")
def route(lat: float, lon: float, facility_id: str):
    with handle_errors():
        f = fetch_one("SELECT facility_id, name, ST_Y(geom) AS lat, ST_X(geom) AS lon FROM facilities WHERE facility_id = %s",
                      (facility_id,))
    if not f:
        raise HTTPException(404, detail={"code": "not_found", "message": f"facility {facility_id} not found"})
    if not routing.osrm_available():
        raise HTTPException(503, detail={"code": "routing_unavailable",
                                         "message": "OSRM not running - see scripts/build_osrm.ps1"})
    try:
        res = routing.route_geometry(lat, lon, f["lat"], f["lon"])
    except httpx.HTTPError as exc:
        raise HTTPException(502, detail={"code": "routing_error", "message": str(exc)[:200]})
    return envelope({"facility": f, **res}, sources=["OpenStreetMap via OSRM"], notes=NOTES)
