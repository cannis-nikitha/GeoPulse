"""Helpers shared by API routers: response envelopes, CSV export, timing and error mapping."""

from __future__ import annotations

import csv
import io
import time
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Iterable

from fastapi import HTTPException, Query
from fastapi.responses import StreamingResponse

from src.analytics.spatial import IncidentFilter, QueryError
from src.api.models import IncidentQuery
from src.db.conn import DatabaseUnavailable


def clean(v: Any) -> Any:
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, dict):
        return {k: clean(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [clean(x) for x in v]
    return v


def envelope(data: Any, *, origin: str | None = "REAL", sources: list[str] | None = None,
             t0: float | None = None, **meta) -> dict:
    m = {"data_origin": origin, "sources": sources or [], **meta}
    if t0 is not None:
        m["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return {"data": clean(data), "meta": m}


def csv_response(rows: Iterable[dict], filename: str) -> StreamingResponse:
    rows = list(rows)
    buf = io.StringIO()
    if rows:
        flat = [{k: (v if not isinstance(v, (dict, list)) else str(v)) for k, v in clean(r).items()} for r in rows]
        w = csv.DictWriter(buf, fieldnames=list(flat[0].keys()))
        w.writeheader()
        w.writerows(flat)
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="{filename}"'})


@contextmanager
def handle_errors():
    """Map domain errors to HTTP errors with the standard error body."""
    try:
        yield
    except QueryError as exc:
        raise HTTPException(status_code=422, detail={"code": "invalid_query", "message": str(exc)})
    except DatabaseUnavailable as exc:
        raise HTTPException(status_code=503, detail={"code": "database_unavailable", "message": str(exc)})


def incident_query(
    date_from: date | None = Query(None, description="inclusive local NYC date, e.g. 2023-01-01"),
    date_to: date | None = Query(None, description="inclusive local NYC date"),
    severity: list[str] = Query([], description="property_damage | injury | fatal (repeatable)"),
    involves: list[str] = Query([], description="pedestrian | cyclist | motorist_only (repeatable)"),
    borough: str | None = Query(None, description="Manhattan, Brooklyn, Queens, Bronx or Staten Island"),
    area_id: str | None = Query(None, description="BORO-<n> or NTA-<code>"),
) -> IncidentFilter:
    try:
        q = IncidentQuery(date_from=date_from, date_to=date_to, severity=severity, involves=involves,
                          borough=borough, area_id=area_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail={"code": "invalid_query", "message": str(exc)})
    return IncidentFilter(**q.model_dump())


def filter_meta(f: IncidentFilter) -> dict:
    return {"filters": {k: (v.isoformat() if isinstance(v, (date, datetime)) else v)
                        for k, v in vars(f).items() if v not in (None, [], "")}}
