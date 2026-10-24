"""Health checks for the API and each configured dependency (real calls with short timeouts)."""

from __future__ import annotations

import time

from fastapi import APIRouter

from src import config
from src.ops import health as ops_health
from src.ops import jobs

router = APIRouter(prefix="/health", tags=["health"])


def _timed(fn):
    t0 = time.perf_counter()
    try:
        detail = fn()
        return {"status": "up", "detail": detail, "latency_ms": round((time.perf_counter() - t0) * 1000, 1)}
    except Exception as exc:
        return {"status": "down", "detail": f"{type(exc).__name__}: {exc}"[:300],
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1)}


def check_postgis():
    from src.db.conn import direct_conn

    with direct_conn() as conn:
        v = conn.execute("SELECT postgis_lib_version() AS v").fetchone()["v"]
        n = conn.execute("SELECT (SELECT count(*) FROM incidents) AS incidents, (SELECT count(*) FROM areas) AS areas")\
            .fetchone()
    return {"postgis": v, **n}


def check_minio():
    import boto3
    from botocore.config import Config

    s3 = boto3.client("s3", endpoint_url=config.S3_ENDPOINT, aws_access_key_id=config.S3_ACCESS_KEY,
                      aws_secret_access_key=config.S3_SECRET_KEY, region_name=config.S3_REGION,
                      config=Config(connect_timeout=3, read_timeout=5, retries={"max_attempts": 1}))
    return {"buckets": [b["Name"] for b in s3.list_buckets().get("Buckets", [])]}


def check_kafka():
    c = ops_health.check_kafka(timeout_ms=3000)
    if c["state"] not in ("running", "verified"):
        raise RuntimeError(c["detail"])
    return c["detail"]


def check_spark():
    state = jobs.container_state("geopulse-spark")
    if state != "running":
        raise RuntimeError(f"spark container state: {state or 'absent'}")
    return {"container": state, "master": jobs.container_state("geopulse-spark-master") or "not started"}


def check_osrm():
    import httpx

    r = httpx.get(f"{config.OSRM_URL}/nearest/v1/driving/-73.9855,40.758", timeout=3)
    r.raise_for_status()
    return {"code": r.json().get("code")}


@router.get("", summary="API liveness")
def health():
    return {"status": "ok", "service": "geopulse-api", "city": config.CITY_NAME}


@router.get("/dependencies", summary="Status of every configured dependency")
def dependencies():
    deps = {"postgis": _timed(check_postgis), "minio": _timed(check_minio), "kafka": _timed(check_kafka),
            "spark": _timed(check_spark), "osrm (optional)": _timed(check_osrm)}
    required = deps["postgis"]["status"] == "up"
    return {"status": "ok" if required else "degraded", "required": ["postgis"], "dependencies": deps}
