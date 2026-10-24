"""Dataset registry, ingestion batches, ETL jobs and data-quality endpoints."""

from __future__ import annotations

import json
import threading
import time
from typing import Literal

import yaml
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from src import config
from src.api.common import csv_response, envelope, handle_errors
from src.db.conn import fetch_all, fetch_one

router = APIRouter(tags=["data operations"])
_running: dict[str, threading.Thread] = {}


@router.get("/datasets", summary="Registered datasets with provenance (REAL vs SIMULATED)")
def datasets():
    reg = yaml.safe_load(config.DATASETS_FILE.read_text(encoding="utf-8"))
    out = []
    for name, spec in reg["datasets"].items():
        mpath = config.LAKE_DIR / "raw" / name / "_manifest.json"
        m = json.loads(mpath.read_text(encoding="utf-8")) if mpath.exists() else {"partitions": {}}
        parts = m["partitions"].values()
        out.append({"dataset": name, "title": spec["title"], "category": spec["category"],
                    "data_origin": spec["data_origin"], "publisher": spec["publisher"], "license": spec["license"],
                    "source_url": spec["source_url"], "connector": spec["connector"], "note": spec.get("note"),
                    "raw_partitions": len(m["partitions"]),
                    "raw_partitions_complete": sum(1 for p in parts if p.get("status") == "COMPLETE"),
                    "raw_rows": sum(p.get("rows", 0) for p in parts if p.get("status") == "COMPLETE")})
    return envelope(out, origin="MIXED", period=reg["period"], city=reg["city"])


@router.get("/ingestion/batches", summary="Ingestion batch history")
def ingestion_batches(dataset: str | None = None, limit: int = Query(50, ge=1, le=500)):
    with handle_errors():
        rows = fetch_all("""SELECT * FROM ingestion_batches WHERE (%(d)s::text IS NULL OR dataset = %(d)s)
                            ORDER BY started_at DESC LIMIT %(l)s""", {"d": dataset, "l": limit})
    return envelope(rows, origin=None)


class RunRequest(BaseModel):
    datasets: list[str] = Field(default_factory=list, description="empty = all")
    force: bool = False
    retry_failed: bool = False


def _launch(name: str, target, *args) -> dict:
    if name in _running and _running[name].is_alive():
        raise HTTPException(409, detail={"code": "already_running", "message": f"{name} is already running"})
    th = threading.Thread(target=target, args=args, daemon=True, name=name)
    th.start()
    _running[name] = th
    return {"accepted": True, "job": name, "started_at": time.strftime("%Y-%m-%dT%H:%M:%S")}


@router.post("/ingestion/run", status_code=202, summary="Re-run ingestion (idempotent; unchanged partitions skipped)")
def run_ingestion(req: RunRequest):
    from src.ingestion.run import ingest_dataset, load_registry

    reg = load_registry()
    names = req.datasets or list(reg["datasets"])
    unknown = [n for n in names if n not in reg["datasets"]]
    if unknown:
        raise HTTPException(422, detail={"code": "unknown_dataset", "message": f"unknown datasets {unknown}"})

    def work():
        for n in names:
            ingest_dataset(n, reg["datasets"][n], reg["period"], force=req.force)

    return envelope(_launch("ingestion", work), origin=None, notes=["poll GET /api/v1/ingestion/batches"])


@router.post("/etl/run", status_code=202, summary="Run the smart-city ETL (incremental, optional retry of failures)")
def run_etl(req: RunRequest):
    from src.etl.city_pipeline import run_city_etl

    return envelope(_launch("city_etl", run_city_etl, req.datasets or None, req.force, req.retry_failed),
                    origin=None, notes=["poll GET /api/v1/etl/jobs"])


@router.get("/etl/jobs", summary="ETL job history")
def etl_jobs(limit: int = Query(50, ge=1, le=500), status: str | None = None):
    with handle_errors():
        rows = fetch_all("""SELECT * FROM etl_jobs WHERE (%(s)s::text IS NULL OR status = %(s)s)
                            ORDER BY started_at DESC LIMIT %(l)s""", {"s": status, "l": limit})
    return envelope(rows, origin=None, running=[n for n, t in _running.items() if t.is_alive()])


@router.get("/etl/jobs/{job_id}", summary="One ETL job with per-partition results and transformation log")
def etl_job(job_id: str):
    path = config.OUTPUTS_DIR / "jobs" / f"etl_{job_id}.json"
    if path.exists():
        return envelope(json.loads(path.read_text(encoding="utf-8")), origin=None)
    with handle_errors():
        row = fetch_one("SELECT * FROM etl_jobs WHERE job_id = %s", (job_id,))
        steps = fetch_all("SELECT * FROM etl_job_steps WHERE job_id = %s", (job_id,))
    if not row:
        raise HTTPException(404, detail={"code": "not_found", "message": f"job {job_id} not found"})
    return envelope({**row, "partitions": steps}, origin=None)


@router.get("/quality/metrics", summary="Data-quality metrics per table (latest processing of each partition)")
def quality_metrics():
    with handle_errors():
        rows = fetch_all("""
            WITH latest AS (SELECT DISTINCT ON (dataset, partition) * FROM etl_job_steps
                            WHERE status = 'SUCCESS' ORDER BY dataset, partition, job_id DESC)
            SELECT table_name, dataset, count(*) AS partitions, sum(input_rows)::bigint AS input_rows,
                   sum(accepted)::bigint AS accepted, sum(rejected)::bigint AS rejected, sum(review)::bigint AS review,
                   sum(duplicates)::bigint AS duplicates,
                   round(sum(accepted)::numeric / nullif(sum(input_rows), 0), 4) AS acceptance_rate
            FROM latest GROUP BY table_name, dataset ORDER BY table_name, dataset""")
        reasons = fetch_all("""SELECT table_name, zone, reason, count(*) AS n FROM quality_records
                               GROUP BY 1, 2, 3 ORDER BY 1, 4 DESC""")
    return envelope({"tables": rows, "reasons": reasons}, origin=None,
                    notes=["acceptance_rate = accepted / input rows; review rows are real but unsafe for "
                           "spatial or time analytics as-is"])


@router.get("/quality/records", summary="Rejected / needs-review records report (paged)")
def quality_records(zone: Literal["rejected", "review"] = "review", table: str | None = None,
                    reason: str | None = None, limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0),
                    format: Literal["json", "csv"] = "json"):
    with handle_errors():
        p = {"z": zone, "t": table, "r": reason, "l": limit, "o": offset}
        where = ("zone = %(z)s AND (%(t)s::text IS NULL OR table_name = %(t)s) "
                 "AND (%(r)s::text IS NULL OR reason = %(r)s)")
        total = fetch_one(f"SELECT count(*) AS n FROM quality_records WHERE {where}", p)["n"]
        rows = fetch_all(f"""SELECT id, zone, table_name, dataset, partition, etl_job_id, reason, record
                             FROM quality_records WHERE {where} ORDER BY id LIMIT %(l)s OFFSET %(o)s""", p)
    if format == "csv":
        return csv_response(rows, f"quality_{zone}.csv")
    return envelope({"total": total, "limit": limit, "offset": offset, "items": rows}, origin=None)
