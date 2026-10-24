"""
GeoPulse smart-city ETL.

    python -m src.etl.city_pipeline                      # all datasets with raw data, incremental
    python -m src.etl.city_pipeline --dataset nyc_collisions --force
    python -m src.etl.city_pipeline --retry-failed       # only partitions that failed last time

For every raw partition (data/lake/raw/<dataset>/<partition>) the matching transform in
city_transforms.py produces accepted / rejected / review rows, written to

    data/lake/clean/<table>/<dataset>__<partition>.parquet
    data/lake/rejected/<table>/<dataset>__<partition>.parquet
    data/lake/review/<table>/<dataset>__<partition>.parquet

Incremental: data/lake/_etl_state.json maps dataset/partition -> raw SHA-256 and the job that
processed it; unchanged partitions are skipped. Jobs are recorded in outputs/jobs/etl_jobs.jsonl
(+ one JSON per job with the full transformation log) and mirrored to PostGIS when reachable.
No external service is required to run this ETL.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd

from src import config
from src.etl.city_transforms import TRANSFORMS, counts

log = logging.getLogger("geopulse.city_etl")
STATE_FILE = config.LAKE_DIR / "_etl_state.json"
JOBS_DIR = config.OUTPUTS_DIR / "jobs"


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def load_state() -> dict:
    return json.loads(STATE_FILE.read_text(encoding="utf-8")) if STATE_FILE.exists() else {}


def save_state(state: dict) -> None:
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1), encoding="utf-8")
    tmp.replace(STATE_FILE)


def write_zone(df: pd.DataFrame, zone: str, table: str, name: str) -> str | None:
    path = config.LAKE_DIR / zone / table / f"{name}.parquet"
    if df.empty:
        path.unlink(missing_ok=True)
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    df = df.copy()
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].astype("string")
    df.to_parquet(path, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    return config.rel(path)


def process_partition(dataset: str, part_key: str, part: dict, job_id: str, origin: str) -> dict:
    table, fn = TRANSFORMS[dataset]
    raw_path = config.LAKE_DIR / "raw" / dataset / part["file"]
    t0 = time.time()
    df, steps = fn(raw_path, dataset, part_key, origin)
    df["etl_job_id"] = job_id
    name = f"{dataset}__{part_key}"
    outputs = {}
    for zone, status in (("clean", "accepted"), ("rejected", "rejected"), ("review", "review")):
        sub = df[df["_status"] == status]
        if zone == "clean":
            sub = sub.drop(columns=["_status", "_reason"])
        else:
            sub = sub.rename(columns={"_reason": "reason"}).drop(columns=["_status"])
        outputs[zone] = write_zone(sub, zone, table, name)
    c = counts(df)
    reasons = (df.loc[df["_status"] != "accepted", "_reason"].value_counts().head(10).to_dict()
               if c["rejected"] + c["review"] else {})
    return {"dataset": dataset, "partition": part_key, "table": table, "status": "SUCCESS", **c,
            "duplicates": int(df["_reason"].astype("string").str.contains("duplicate", na=False).sum()),
            "reasons": {str(k): int(v) for k, v in reasons.items()}, "steps": steps, "outputs": outputs,
            "raw_sha256": part["sha256"], "seconds": round(time.time() - t0, 2)}


def run_city_etl(datasets: list[str] | None = None, force: bool = False, retry_failed: bool = False) -> dict:
    import yaml

    config.ensure_dirs()
    JOBS_DIR.mkdir(parents=True, exist_ok=True)
    registry = yaml.safe_load(config.DATASETS_FILE.read_text(encoding="utf-8"))["datasets"]
    state = load_state()
    job_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    job = {"job_id": job_id, "job_type": "city_etl", "started_at_utc": now_utc(), "force": force,
           "retry_failed": retry_failed, "partitions": [], "errors": []}
    t0 = time.time()
    targets = datasets or [d for d in TRANSFORMS if (config.LAKE_DIR / "raw" / d / "_manifest.json").exists()]

    for dataset in targets:
        if dataset not in TRANSFORMS:
            job["errors"].append({"dataset": dataset, "error": "no transform registered"})
            continue
        mpath = config.LAKE_DIR / "raw" / dataset / "_manifest.json"
        if not mpath.exists():
            job["errors"].append({"dataset": dataset, "error": "no raw data - run ingestion first"})
            log.warning("%s: no raw data (run python -m src.ingestion.run --dataset %s)", dataset, dataset)
            continue
        manifest = json.loads(mpath.read_text(encoding="utf-8"))
        origin = registry.get(dataset, {}).get("data_origin", "REAL")
        ds_state = state.setdefault(dataset, {})
        for key, part in sorted(manifest["partitions"].items()):
            if part.get("status") != "COMPLETE":
                job["partitions"].append({"dataset": dataset, "partition": key, "status": "RAW_NOT_AVAILABLE",
                                          "error": part.get("error")})
                continue
            prev = ds_state.get(key, {})
            if retry_failed and prev.get("status") != "FAILED":
                continue
            if not force and prev.get("status") == "SUCCESS" and prev.get("raw_sha256") == part["sha256"]:
                job["partitions"].append({"dataset": dataset, "partition": key, "status": "UNCHANGED_SKIPPED"})
                continue
            try:
                res = process_partition(dataset, key, part, job_id, origin)
                ds_state[key] = {"status": "SUCCESS", "raw_sha256": part["sha256"], "job_id": job_id,
                                 "processed_at_utc": now_utc(), "accepted": res["accepted"]}
                log.info("%s/%s -> %s: %s accepted, %s rejected, %s review (%ss)", dataset, key, res["table"],
                         f"{res['accepted']:,}", f"{res['rejected']:,}", f"{res['review']:,}", res["seconds"])
            except Exception as exc:
                res = {"dataset": dataset, "partition": key, "status": "FAILED", "error": repr(exc)[:500],
                       "traceback": traceback.format_exc()[-1500:]}
                ds_state[key] = {"status": "FAILED", "raw_sha256": part["sha256"], "job_id": job_id,
                                 "error": repr(exc)[:300]}
                log.error("%s/%s FAILED: %s", dataset, key, exc)
            job["partitions"].append(res)
            save_state(state)

    done = [p for p in job["partitions"] if p.get("status") == "SUCCESS"]
    failed = [p for p in job["partitions"] if p.get("status") == "FAILED"]
    job["totals"] = {k: sum(p.get(k, 0) for p in done) for k in ("input", "accepted", "rejected", "review", "duplicates")}
    job["partitions_processed"], job["partitions_failed"] = len(done), len(failed)
    job["partitions_skipped"] = sum(1 for p in job["partitions"] if p.get("status") == "UNCHANGED_SKIPPED")
    job["status"] = "FAILED" if failed and not done else ("PARTIAL" if failed or job["errors"] else "SUCCESS")
    job["completed_at_utc"] = now_utc()
    job["duration_seconds"] = round(time.time() - t0, 2)
    (JOBS_DIR / f"etl_{job_id}.json").write_text(json.dumps(job, indent=1, default=str), encoding="utf-8")
    summary = {k: job[k] for k in ("job_id", "job_type", "status", "started_at_utc", "completed_at_utc",
                                   "duration_seconds", "totals", "partitions_processed", "partitions_failed",
                                   "partitions_skipped")}
    with open(JOBS_DIR / "etl_jobs.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(summary) + "\n")
    try:
        from src.db.jobs import upsert_etl_job
        upsert_etl_job(job)
    except Exception as exc:
        log.debug("ETL job not mirrored to database: %s", exc)
    return job


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="GeoPulse smart-city ETL")
    ap.add_argument("--dataset", action="append")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--retry-failed", action="store_true")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    job = run_city_etl(a.dataset, a.force, a.retry_failed)
    t = job["totals"]
    print(f"\nETL job {job['job_id']}: {job['status']} in {job['duration_seconds']} s - processed "
          f"{job['partitions_processed']}, skipped {job['partitions_skipped']}, failed {job['partitions_failed']} "
          f"partitions; input {t['input']:,}, accepted {t['accepted']:,}, rejected {t['rejected']:,}, "
          f"review {t['review']:,}")
    return {"SUCCESS": 0, "PARTIAL": 1}.get(job["status"], 2)


if __name__ == "__main__":
    sys.exit(main())
