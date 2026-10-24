"""Areas, facilities, pollution, weather and regional comparison endpoints."""

from __future__ import annotations

import time
from datetime import date
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query

from src.analytics import spatial as s
from src.analytics.spatial import IncidentFilter
from src.api.common import csv_response, envelope, filter_meta, handle_errors, incident_query
from src.api.models import Envelope, Facility
from src.db.conn import fetch_all, fetch_one

router = APIRouter(tags=["places"])


@router.get("/areas", summary="List boroughs or neighbourhood tabulation areas")
def list_areas(area_type: Literal["borough", "nta"] = "borough", borough: str | None = None,
               include_geometry: bool = False):
    t0 = time.perf_counter()
    geom = ", ST_AsGeoJSON(ST_SimplifyPreserveTopology(geom, 0.0002), 6)::json AS geometry" if include_geometry else ""
    with handle_errors():
        rows = fetch_all(f"""SELECT area_id, area_type, name, borough, round(area_km2::numeric, 3) AS area_km2{geom}
                             FROM areas WHERE area_type = %(t)s AND (%(b)s::text IS NULL OR borough = %(b)s)
                             ORDER BY borough, name""", {"t": area_type, "b": borough})
    return envelope(rows, sources=["NYC DCP borough and 2020 NTA boundaries"], t0=t0)


@router.get("/areas/{area_code}", summary="Statistics for one area (BORO-<n> or NTA-<code>)")
def area_detail(area_code: str, f: IncidentFilter = Depends(incident_query)):
    t0 = time.perf_counter()
    with handle_errors():
        area = fetch_one("SELECT area_id, area_type, name, borough, area_km2, ST_AsGeoJSON(geom, 6)::json AS geometry "
                         "FROM areas WHERE area_id = %s", (area_code,))
        if not area:
            raise HTTPException(404, detail={"code": "not_found", "message": f"area {area_code} not found"})
        summary = s.polygon_summary(area["geometry"], f)
    return envelope({**{k: v for k, v in area.items() if k != "geometry"}, **summary}, t0=t0, **filter_meta(f))


@router.get("/facilities/nearby", response_model=Envelope[list[Facility]],
            summary="Nearest hospitals / clinics / firehouses to a point (straight-line)")
def facilities_nearby(lat: float = Query(..., examples=[40.758]), lon: float = Query(..., examples=[-73.9855]),
                      k: int = Query(5, ge=1, le=50),
                      types: list[Literal["hospital", "clinic", "firehouse"]] = Query(["hospital"]),
                      radius_m: float | None = Query(None, gt=0, le=50_000)):
    t0 = time.perf_counter()
    with handle_errors():
        rows = s.nearest_facilities(lat, lon, k, list(types), radius_m)
    return envelope(rows, sources=["NYS DOH Health Facility General Information", "FDNY Firehouse Listing"], t0=t0,
                    notes=["straight_line_m is great-circle distance, not road travel distance",
                           "capabilities are quoted from the source register; bed or service availability "
                           "is not known"])


@router.get("/pollution/stations", summary="Air-quality stations with summary statistics")
def pollution_stations(parameter: Literal["pm25", "no2"] = "pm25", date_from: date | None = None,
                       date_to: date | None = None, threshold: float | None = Query(None, ge=0),
                       format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        rows = s.aq_station_summary(parameter, date_from, date_to, threshold)
    if format == "csv":
        return csv_response(rows, f"aq_stations_{parameter}.csv")
    return envelope(rows, sources=["US EPA AQS hourly data"], t0=t0, parameter=parameter, threshold=threshold,
                    units="pm25 µg/m³, no2 ppb")


@router.get("/pollution/high", summary="Stations exceeding a threshold (share of hours above it)")
def pollution_high(parameter: Literal["pm25", "no2"] = "pm25", threshold: float = Query(35.0, ge=0),
                   date_from: date | None = None, date_to: date | None = None, min_share: float = Query(0, ge=0, le=1)):
    t0 = time.perf_counter()
    with handle_errors():
        rows = [r for r in s.aq_station_summary(parameter, date_from, date_to, threshold)
                if r["hours"] and r["hours_above_threshold"] / r["hours"] >= min_share
                and r["hours_above_threshold"] > 0]
    for r in rows:
        r["share_above"] = round(r["hours_above_threshold"] / r["hours"], 4)
    rows.sort(key=lambda r: -r["share_above"])
    return envelope(rows, sources=["US EPA AQS hourly data"], t0=t0, threshold=threshold, parameter=parameter)


@router.get("/pollution/by-area", summary="Average pollution per area (stations joined to polygons)")
def pollution_by_area(area_type: Literal["borough", "nta"] = "borough", parameter: Literal["pm25", "no2"] = "pm25",
                      date_from: date | None = None, date_to: date | None = None):
    t0 = time.perf_counter()
    with handle_errors():
        rows = s.area_pollution(area_type, parameter, date_from, date_to)
    return envelope(rows, sources=["US EPA AQS hourly data"], t0=t0, method="ST_Within(station, area)",
                    notes=["areas without a monitoring station are absent, not zero"])


@router.get("/weather/aggregate", summary="Weather aggregated by borough and time bucket")
def weather_aggregate(granularity: Literal["day", "week", "month", "year"] = "month", borough: str | None = None,
                      date_from: date | None = None, date_to: date | None = None,
                      format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        rows = fetch_all("""
            SELECT place AS borough, date_trunc(%(g)s, observed_at_local) AS bucket, count(*) AS hours,
                   round(avg(temperature_c)::numeric, 2) AS mean_temp_c,
                   round(sum(precipitation_mm)::numeric, 1) AS precipitation_mm,
                   count(*) FILTER (WHERE precipitation_mm >= 0.5) AS wet_hours,
                   round(sum(snowfall_cm)::numeric, 1) AS snowfall_cm
            FROM weather_hourly
            WHERE (%(b)s::text IS NULL OR place = %(b)s)
              AND (%(f)s::date IS NULL OR observed_at_local >= %(f)s::date)
              AND (%(t)s::date IS NULL OR observed_at_local < %(t)s::date + 1)
            GROUP BY 1, 2 ORDER BY 1, 2""", {"g": granularity, "b": borough, "f": date_from, "t": date_to})
    if format == "csv":
        return csv_response(rows, f"weather_{granularity}.csv")
    return envelope(rows, sources=["Open-Meteo historical archive (one grid point per borough)"], t0=t0)


@router.get("/weather/incidents", summary="Weather and incidents aggregated together by borough and time")
def weather_incidents(granularity: Literal["day", "week", "month"] = "day", borough: str | None = None,
                      date_from: date | None = None, date_to: date | None = None, limit: int = Query(400, le=5000)):
    t0 = time.perf_counter()
    with handle_errors():
        rows = fetch_all("""
            WITH w AS (SELECT place AS borough, date_trunc(%(g)s, observed_at_local) AS bucket,
                              round(sum(precipitation_mm)::numeric, 1) AS precipitation_mm,
                              round(avg(temperature_c)::numeric, 1) AS mean_temp_c, count(*) AS weather_hours
                       FROM weather_hourly GROUP BY 1, 2),
                 i AS (SELECT borough, date_trunc(%(g)s, occurred_at_local) AS bucket, count(*) AS incidents,
                              count(*) FILTER (WHERE severity <> 'property_damage') AS casualty_incidents
                       FROM incidents WHERE borough IS NOT NULL GROUP BY 1, 2)
            SELECT w.borough, w.bucket, w.precipitation_mm, w.mean_temp_c, w.weather_hours,
                   coalesce(i.incidents, 0) AS incidents, coalesce(i.casualty_incidents, 0) AS casualty_incidents
            FROM w LEFT JOIN i USING (borough, bucket)
            WHERE (%(b)s::text IS NULL OR w.borough = %(b)s)
              AND (%(f)s::date IS NULL OR w.bucket >= %(f)s::date)
              AND (%(t)s::date IS NULL OR w.bucket < %(t)s::date + 1)
            ORDER BY w.bucket, w.borough LIMIT %(lim)s""",
                         {"g": granularity, "b": borough, "f": date_from, "t": date_to, "lim": limit})
    return envelope(rows, sources=["Open-Meteo", "NYPD collisions"], t0=t0,
                    notes=["incidents = 0 means no recorded collision in that bucket within a covered period"])


@router.get("/regions/compare", summary="Compare incidents, congestion and pollution across boroughs")
def regions_compare(f: IncidentFilter = Depends(incident_query), format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        rows = s.compare_regions(f)
    if format == "csv":
        return csv_response(rows, "regions_compare.csv")
    return envelope(rows, sources=["NYPD collisions", "NYC DOT traffic speeds", "US EPA AQS"], t0=t0,
                    **filter_meta(f), notes=["each metric reports its own observation count; null = no data"])
