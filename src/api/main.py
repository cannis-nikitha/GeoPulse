"""
GeoPulse smart-city API (FastAPI).

    .venv\\Scripts\\python -m uvicorn src.api.main:app --port 8000
    OpenAPI docs: http://localhost:8000/docs   (ReDoc: /redoc)

All analytical endpoints live under /api/v1 and return {"data": ..., "meta": {...}};
errors return {"error": {"code", "message", "details"}} with an appropriate HTTP status.
"""

from __future__ import annotations

import logging
import time
import uuid

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from src import config
from src.api.routers import data_ops, health, incidents, places

log = logging.getLogger("geopulse.api")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s %(message)s")

app = FastAPI(
    title="GeoPulse Smart-City API",
    version="1.0.0",
    description=(
        "Spatial Big Data intelligence for New York City: real NYPD collisions, NYC DOT traffic speeds, "
        "Open-Meteo weather, US EPA air quality and NYS DOH / FDNY facilities. Simulated data is always "
        "labelled `data_origin = SIMULATED`; predictions are experimental risk estimates."),
    openapi_tags=[{"name": "incidents"}, {"name": "places"}, {"name": "data operations"}, {"name": "health"}],
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "POST"], allow_headers=["*"])


@app.middleware("http")
async def timing_and_request_id(request: Request, call_next):
    rid = uuid.uuid4().hex[:10]
    t0 = time.perf_counter()
    response = await call_next(request)
    ms = (time.perf_counter() - t0) * 1000
    response.headers["X-Request-ID"] = rid
    response.headers["X-Elapsed-ms"] = f"{ms:.1f}"
    log.info("%s %s %s %.1fms rid=%s", request.method, request.url.path, response.status_code, ms, rid)
    return response


def _error(status: int, code: str, message: str, details=None) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message, "details": details}})


@app.exception_handler(HTTPException)
async def http_error(_: Request, exc: HTTPException):
    if isinstance(exc.detail, dict) and "code" in exc.detail:
        return _error(exc.status_code, exc.detail["code"], exc.detail.get("message", ""), exc.detail.get("details"))
    return _error(exc.status_code, "http_error", str(exc.detail))


@app.exception_handler(RequestValidationError)
async def validation_error(_: Request, exc: RequestValidationError):
    details = [{"loc": list(e["loc"]), "msg": e["msg"]} for e in exc.errors()]
    return _error(422, "validation_error", "request parameters failed validation", details)


@app.exception_handler(Exception)
async def unhandled(_: Request, exc: Exception):
    log.exception("unhandled error")
    return _error(500, "internal_error", f"{type(exc).__name__}: {exc}"[:300])


API = "/api/v1"
app.include_router(health.router)
for r in (incidents.router, places.router, data_ops.router):
    app.include_router(r, prefix=API)


def _optional_routers() -> None:
    """Routers added by later stages; imported lazily so the core API starts without them."""
    import importlib

    for mod in ("analytics", "spark_jobs", "streaming", "predictions", "routing", "ask"):
        try:
            m = importlib.import_module(f"src.api.routers.{mod}")
            app.include_router(m.router, prefix=API)
        except ModuleNotFoundError as exc:
            if exc.name != f"src.api.routers.{mod}":
                raise


_optional_routers()


@app.get("/", include_in_schema=False)
def root():
    return {"service": "GeoPulse Smart-City API", "docs": "/docs", "health": "/health/dependencies",
            "city": config.CITY_NAME}
