"""Correlation and historical-trend endpoints (precomputed views + SciPy statistics)."""

from __future__ import annotations

import time
from datetime import date
from typing import Literal

from fastapi import APIRouter, Query

from src.analytics import correlation as corr
from src.analytics import trends
from src.api.common import csv_response, envelope, handle_errors

router = APIRouter(prefix="/analytics", tags=["analytics"])
Metric = Literal["incidents", "casualty_incidents", "precip_mm", "temp_c", "snow_cm", "speed_kmh", "pm25", "no2_ppb"]
SRC = ["NYPD collisions", "Open-Meteo", "NYC DOT traffic speeds", "US EPA AQS"]


@router.get("/correlation", summary="Pearson/Spearman correlation between two borough-day metrics")
def correlation(x: Metric = "precip_mm", y: Metric = "incidents",
                method: Literal["pearson", "spearman"] = "spearman", borough: str | None = None,
                date_from: date | None = None, date_to: date | None = None, min_n: int = Query(30, ge=10)):
    t0 = time.perf_counter()
    with handle_errors():
        res = corr.correlate(x, y, borough, date_from, date_to, method, min_n)
    return envelope(res, sources=SRC, t0=t0)


@router.get("/rainfall-incidents", summary="Incidents on wet vs dry days per borough (Mann-Whitney U)")
def rainfall_incidents(wet_mm: float = Query(5.0, gt=0), borough: str | None = None,
                       date_from: date | None = None, date_to: date | None = None):
    t0 = time.perf_counter()
    with handle_errors():
        res = corr.rainfall_vs_incidents(borough, date_from, date_to, wet_mm)
    return envelope(res, sources=SRC[:2], t0=t0)


@router.get("/overlap", summary="Neighbourhoods where several adverse conditions overlap")
def overlap(top: int = Query(20, ge=1, le=262), quantile: float = Query(0.75, ge=0.5, le=0.95)):
    t0 = time.perf_counter()
    with handle_errors():
        res = corr.overlap_conditions(top, quantile)
    return envelope(res, sources=SRC, t0=t0)


@router.get("/trends/timeseries", summary="Metric time series with observation counts and coverage")
def timeseries(metric: Literal["incidents", "casualty_incidents", "fatal_incidents", "precip_mm", "temp_c",
                               "speed_kmh", "pm25", "no2_ppb"] = "incidents",
               granularity: Literal["day", "week", "month", "year"] = "month", borough: str | None = None,
               date_from: date | None = None, date_to: date | None = None, format: Literal["json", "csv"] = "json"):
    t0 = time.perf_counter()
    with handle_errors():
        res = trends.time_series(metric, granularity, borough, date_from, date_to)
    if format == "csv":
        return csv_response(res["items"], f"{metric}_{granularity}.csv")
    return envelope(res, sources=SRC, t0=t0)


@router.get("/trends/compare", summary="Compare two periods (percentage change only with a valid baseline)")
def compare(metric: Literal["incidents", "casualty_incidents", "fatal_incidents", "precip_mm", "temp_c", "speed_kmh",
                            "pm25", "no2_ppb"] = "incidents",
            a_from: date = date(2019, 1, 1), a_to: date = date(2019, 12, 31),
            b_from: date = date(2023, 1, 1), b_to: date = date(2023, 12, 31), borough: str | None = None):
    t0 = time.perf_counter()
    with handle_errors():
        res = trends.compare_periods(metric, a_from, a_to, b_from, b_to, borough)
    return envelope(res, sources=SRC, t0=t0)


@router.get("/trends/rankings", summary="Rank areas by incidents, density or pollution")
def rankings(metric: Literal["incidents", "casualty_incidents", "incidents_per_km2", "pm25", "speed_kmh"] =
             "incidents_per_km2", area_type: Literal["nta", "borough"] = "nta", top: int = Query(10, ge=1, le=262),
             date_from: date | None = None, date_to: date | None = None):
    t0 = time.perf_counter()
    with handle_errors():
        rows = trends.rankings(metric, date_from, date_to, top, area_type)
    return envelope(rows, sources=SRC, t0=t0)


@router.get("/trends/increasing", summary="Areas with statistically increasing incident activity (Mann-Kendall)")
def increasing(date_from: date = date(2021, 1, 1), date_to: date = date(2023, 12, 31),
               alpha: float = Query(0.05, gt=0, lt=0.5), top: int = Query(15, ge=1, le=100)):
    t0 = time.perf_counter()
    with handle_errors():
        res = trends.increasing_areas(date_from, date_to, alpha, top=top)
    return envelope(res, sources=SRC[:1], t0=t0)


@router.get("/trends/patterns", summary="Recurring hour x weekday incident pattern")
def patterns(borough: str | None = None):
    t0 = time.perf_counter()
    with handle_errors():
        res = trends.hour_weekday_profile(borough)
    return envelope(res, sources=SRC[:1], t0=t0)
