"""Submit supported Spark analytical jobs and read their metadata / results."""

from __future__ import annotations

import subprocess
import threading
from typing import Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from src import config
from src.api.common import envelope, handle_errors
from src.db.conn import fetch_all, fetch_one
from src.ops import jobs

router = APIRouter(prefix="/spark", tags=["spark"])
SCRIPT = "src/spark/city_jobs.py"
MASTERS = {"local": "local[*]", "cluster": "spark://spark-master:7077"}
_active: dict[str, threading.Thread] = {}


class SparkJobRequest(BaseModel):
    job: Literal["export_incidents", "incident_aggregation", "hotspots", "pollution_analysis", "historical_stats"]
    partitions: int = Field(8, ge=1, le=256)
    cell_m: int = Field(500, ge=100, le=5000)
    salt: int = Field(1, ge=1, le=64, description="salting factor for skewed keys (hotspots)")
    target: Literal["local", "cluster"] = Field("local", description="cluster requires `--profile cluster`")


@router.post("/jobs", status_code=202, summary="Submit a Spark job (runs asynchronously in the spark container)")
def submit(req: SparkJobRequest):
    if jobs.container_state("geopulse-spark") != "running":
        raise HTTPException(503, detail={"code": "spark_unavailable",
                                         "message": "start Spark: docker compose --profile spark up -d"})
    if req.target == "cluster" and jobs.container_state("geopulse-spark-master") != "running":
        raise HTTPException(503, detail={"code": "cluster_unavailable",
                                         "message": "start the cluster: docker compose --profile cluster up -d"})
    if req.job in _active and _active[req.job].is_alive():
        raise HTTPException(409, detail={"code": "already_running", "message": f"{req.job} is already running"})
    cmd = jobs.spark_submit_cmd(SCRIPT, "--job", req.job, "--partitions", str(req.partitions),
                                "--cell-m", str(req.cell_m), "--salt", str(req.salt),
                                master=MASTERS[req.target], driver_memory="2g")
    log_path = config.LOGS_DIR / f"spark_city_{req.job}.log"

    def run():
        config.ensure_dirs()
        with open(log_path, "w", encoding="utf-8") as fh:
            subprocess.run(cmd, cwd=config.PROJECT_ROOT, stdout=fh, stderr=subprocess.STDOUT, timeout=3600)

    th = threading.Thread(target=run, daemon=True)
    th.start()
    _active[req.job] = th
    return envelope({"accepted": True, "job": req.job, "target": req.target, "log": config.rel(log_path)},
                    origin=None, notes=["poll GET /api/v1/spark/jobs?job_name=" + req.job])


@router.get("/jobs", summary="Spark job history (status, workers, partitions, rows, duration)")
def list_jobs(job_name: str | None = None, limit: int = Query(50, ge=1, le=500)):
    with handle_errors():
        rows = fetch_all("""SELECT job_id, job_name, status, master, workers, cores, partitions, input_uri, output_uri,
                                   input_rows, output_rows, duration_s, started_at, completed_at, error
                            FROM spark_jobs WHERE (%(n)s::text IS NULL OR job_name = %(n)s)
                            ORDER BY started_at DESC LIMIT %(l)s""", {"n": job_name, "l": limit})
    return envelope(rows, origin=None, running=[k for k, t in _active.items() if t.is_alive()])


@router.get("/jobs/{job_id}", summary="One Spark job with its configuration")
def get_job(job_id: str):
    with handle_errors():
        row = fetch_one("SELECT * FROM spark_jobs WHERE job_id = %s", (job_id,))
    if not row:
        raise HTTPException(404, detail={"code": "not_found", "message": f"spark job {job_id} not found"})
    return envelope(row, origin=None)


@router.get("/jobs/{job_id}/result", summary="Result rows written by a Spark job (from the MinIO lake)")
def job_result(job_id: str, limit: int = Query(200, ge=1, le=5000)):
    from src.lake.s3 import read_parquet_prefix

    with handle_errors():
        row = fetch_one("SELECT job_name, status, output_uri FROM spark_jobs WHERE job_id = %s", (job_id,))
    if not row:
        raise HTTPException(404, detail={"code": "not_found", "message": f"spark job {job_id} not found"})
    if row["status"] != "SUCCESS" or not row["output_uri"]:
        raise HTTPException(409, detail={"code": "no_result", "message": f"job status {row['status']}"})
    prefix = row["output_uri"].split(f"{config.S3_BUCKET}/", 1)[-1]
    try:
        df = read_parquet_prefix(prefix, limit=limit)
    except Exception as exc:
        raise HTTPException(503, detail={"code": "lake_unavailable", "message": str(exc)[:300]})
    sort_col = next((c for c in ("incidents", "valid_days") if c in df.columns), None)
    if sort_col:
        df = df.sort_values(sort_col, ascending=False)
    return envelope(df.to_dict("records"), origin="REAL", sources=[row["output_uri"]], job=row["job_name"])


# ------------------------------------------------------------------ benchmarks

@router.get("/benchmarks", summary="Benchmark runs (pandas baseline vs Spark local and standalone)")
def benchmark_runs():
    with handle_errors():
        rows = fetch_all("""SELECT run_id, min(created_at) AS created_at, count(*) AS measurements,
                                   array_agg(DISTINCT mode) AS modes, array_agg(DISTINCT task) AS tasks,
                                   max(dataset_rows) AS max_rows
                            FROM benchmark_runs GROUP BY run_id ORDER BY 2 DESC""")
    return envelope(rows, origin="REAL")


@router.get("/benchmarks/{run_id}", summary="Benchmark summary: medians, throughput, speedup and efficiency")
def benchmark_detail(run_id: str, task: str | None = None):
    import pandas as pd

    from src.benchmark.run import summarise

    with handle_errors():
        rows = fetch_all("SELECT * FROM benchmark_runs WHERE run_id = %s", (run_id,))
    if not rows:
        raise HTTPException(404, detail={"code": "not_found", "message": f"benchmark run {run_id} not found"})
    summary = summarise(rows)
    if task:
        summary = summary[summary["task"] == task]
    env = rows[0]["environment"]
    records = summary.to_dict("records")
    import math
    for r in records:
        for k, v in list(r.items()):
            if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                r[k] = None
    return envelope({"environment": env, "summary": records},
                    origin="REAL",
                    notes=["speedup_vs_local1 = T(Spark local[1]) / T(config); efficiency = speedup / cores",
                           "all Spark modes, including the 2-worker standalone cluster, ran on one physical machine",
                           "replication > 1 means real rows repeated to scale the dataset, not synthetic records"])
