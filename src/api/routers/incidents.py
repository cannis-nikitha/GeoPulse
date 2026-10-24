"""Incident retrieval and aggregation endpoints (real NYPD collision records)."""

from __future__ import annotations

import time
from typing import Literal

from fastapi import APIRouter, Body, Depends, Query

from src.analytics import spatial as s
from src.api.common import csv_response, envelope, filter_meta, handle_errors, incident_query
from src.api.models import AreaCount, Envelope, Hotspot, Incident, Page, PolygonQuery
from src.analytics.spatial import IncidentFilter

router = APIRouter(prefix="/incidents", tags=["incidents"])
SRC = ["nyc_collisions (NYPD Motor Vehicle Collisions, NYC Open Data)"]


@router.get("/bbox", response_model=Envelope[Page[Incident]], summary="Incidents inside a bounding box")
def incidents_bbox(min_lon: float = Query(..., examples=[-74.0]), min_lat: float = Query(..., examples=[40.70]),
                   max_lon: float = Query(..., examples=[-73.98]), max_lat: float = Query(..., examples=[40.72]),
                   f: IncidentFilter = Depends(incident_query),
                   limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0),
                   format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        page = s.incidents_in_bbox(min_lon, min_lat, max_lon, max_lat, f, limit, offset)
    if format == "csv":
        return csv_response(page["items"], "incidents_bbox.csv")
    return envelope(page, sources=SRC, t0=t0, **filter_meta(f))


@router.get("/radius", response_model=Envelope[Page[Incident]], summary="Incidents within a radius (metres)")
def incidents_radius(lat: float = Query(..., examples=[40.758]), lon: float = Query(..., examples=[-73.9855]),
                     radius_m: float = Query(500, gt=0, le=50_000), f: IncidentFilter = Depends(incident_query),
                     limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0),
                     format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        page = s.incidents_in_radius(lat, lon, radius_m, f, limit, offset)
    if format == "csv":
        return csv_response(page["items"], "incidents_radius.csv")
    return envelope(page, sources=SRC, t0=t0, distance="geodesic metres (geography)", **filter_meta(f))


@router.post("/polygon", response_model=Envelope[Page[Incident]], summary="Incidents inside a GeoJSON polygon")
def incidents_polygon(body: PolygonQuery = Body(...)):
    t0 = time.perf_counter()
    f = IncidentFilter(**body.model_dump(exclude={"polygon", "limit", "offset"}))
    with handle_errors():
        page = s.incidents_in_polygon(body.polygon, f, body.limit, body.offset)
    return envelope(page, sources=SRC, t0=t0, **filter_meta(f))


@router.post("/polygon/summary", summary="Analytical summary for a user-selected area")
def polygon_summary(body: PolygonQuery = Body(...)):
    t0 = time.perf_counter()
    f = IncidentFilter(**body.model_dump(exclude={"polygon", "limit", "offset"}))
    with handle_errors():
        data = s.polygon_summary(body.polygon, f)
    return envelope(data, sources=SRC + ["facilities", "aq_stations"], t0=t0, **filter_meta(f))


@router.get("/counts", summary="Incident counts by type, severity, location attribute or time")
def incident_counts(by: Literal["time", "incident_type", "severity", "borough", "involves", "contributing_factor",
                                "vehicle_type"] = "severity",
                    granularity: Literal["hour", "day", "week", "month", "year"] = "month",
                    f: IncidentFilter = Depends(incident_query), format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        rows = s.counts_by(by, f, granularity)
    if format == "csv":
        return csv_response(rows, f"incident_counts_by_{by}.csv")
    return envelope(rows, sources=SRC, t0=t0, by=by, granularity=granularity if by == "time" else None,
                    **filter_meta(f), notes=["time buckets use local NYC time"])


@router.get("/by-area", response_model=Envelope[list[AreaCount]], summary="Incident counts per borough or NTA")
def incidents_by_area(area_type: Literal["borough", "nta"] = "nta", limit: int = Query(300, ge=1, le=300),
                      f: IncidentFilter = Depends(incident_query), format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        rows = s.counts_by_area(area_type, f, limit)
    if format == "csv":
        return csv_response(rows, f"incidents_by_{area_type}.csv")
    return envelope(rows, sources=SRC + [f"{area_type} polygons (NYC DCP)"], t0=t0, method="spatial join ST_Within",
                    **filter_meta(f))


@router.get("/hotspots", response_model=Envelope[list[Hotspot]], summary="Most frequent incident hotspots (grid)")
def incident_hotspots(cell_m: int = Query(500, ge=100, le=5000), top: int = Query(20, ge=1, le=200),
                      min_count: int = Query(5, ge=1), f: IncidentFilter = Depends(incident_query)):
    t0 = time.perf_counter()
    with handle_errors():
        res = s.hotspots(f, cell_m, top, min_count)
    return envelope(res["items"], sources=SRC, t0=t0, method=res["method"], grid_crs=res["crs_for_grid"],
                    cell_m=cell_m, **filter_meta(f))
