"""
GeoPulse ingestion runner.

    python -m src.ingestion.run --list
    python -m src.ingestion.run --dataset nyc_collisions
    python -m src.ingestion.run --all [--force] [--workers 4]

Idempotency: each dataset keeps data/lake/raw/<dataset>/_manifest.json. A partition whose
file exists and whose SHA-256 matches the manifest is skipped unless --force. Every run is
recorded as an ingestion batch (source, URL, licence, data_origin, rows, status, duration)
in outputs/jobs/ingestion_batches.jsonl and, when PostGIS is reachable, in the database.
An unavailable source marks its partitions FAILED and the run continues with the others.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import yaml

from src import config
from src.ingestion.connectors import CONNECTORS, Partition

log = logging.getLogger("geopulse.ingestion")
JOBS_DIR = config.OUTPUTS_DIR / "jobs"


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def load_registry() -> dict:
    return yaml.safe_load(config.DATASETS_FILE.read_text(encoding="utf-8"))


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def dataset_dir(name: str) -> Path:
    d = config.LAKE_DIR / "raw" / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def read_manifest(name: str) -> dict:
    p = dataset_dir(name) / "_manifest.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {"dataset": name, "partitions": {}}


def write_manifest(name: str, manifest: dict) -> None:
    p = dataset_dir(name) / "_manifest.json"
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    tmp.replace(p)


def record_batch(batch: dict) -> None:
    JOBS_DIR.mkdir(parents=True, exist_ok=True)
    with open(JOBS_DIR / "ingestion_batches.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(batch) + "\n")
    try:  # mirror into PostGIS when available (optional for ingestion)
        from src.db.jobs import upsert_ingestion_batch
        upsert_ingestion_batch(batch)
    except Exception as exc:  # database down or not initialised: the JSONL record is authoritative
        log.debug("batch not mirrored to database: %s", exc)


def ingest_dataset(name: str, spec: dict, period: dict, force: bool = False, workers: int = 4) -> dict:
    connector = CONNECTORS.get(spec["connector"])
    batch = {"batch_id": uuid.uuid4().hex[:12], "dataset": name, "title": spec["title"],
             "category": spec["category"], "data_origin": spec["data_origin"], "publisher": spec["publisher"],
             "license": spec["license"], "source_url": spec["source_url"], "started_at_utc": now_utc(),
             "partitions_total": 0, "partitions_fetched": 0, "partitions_skipped": 0, "partitions_failed": 0,
             "rows_fetched": 0, "errors": {}}
    t0 = time.time()
    if connector is None:
        batch.update(status="SKIPPED", note=f"connector '{spec['connector']}' is not a network source")
        return batch

    manifest = read_manifest(name)
    manifest.update({k: spec[k] for k in ("title", "category", "data_origin", "publisher", "license", "source_url")})
    parts: list[Partition] = connector(name, spec.get("params", {}), period)
    batch["partitions_total"] = len(parts)
    ddir = dataset_dir(name)

    def run_one(part: Partition):
        path = ddir / part.filename
        prev = manifest["partitions"].get(part.key)
        if not force and prev and prev.get("status") == "COMPLETE" and path.exists() and sha256(path) == prev["sha256"]:
            return part.key, "skipped", prev, None
        t = time.time()
        try:
            rows = part.fetch(path)
            info = {"file": part.filename, "rows": rows, "sha256": sha256(path), "bytes": path.stat().st_size,
                    "fetched_at_utc": now_utc(), "seconds": round(time.time() - t, 1), "request": part.request,
                    "status": "COMPLETE", "batch_id": batch["batch_id"]}
            return part.key, "fetched", info, None
        except Exception as exc:
            return part.key, "failed", {"status": "FAILED", "error": repr(exc)[:500],
                                        "fetched_at_utc": now_utc(), "request": part.request}, exc

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = [pool.submit(run_one, p) for p in parts]
        for fut in as_completed(futures):
            key, outcome, info, exc = fut.result()
            if outcome == "skipped":
                batch["partitions_skipped"] += 1
            elif outcome == "fetched":
                batch["partitions_fetched"] += 1
                batch["rows_fetched"] += info["rows"]
                manifest["partitions"][key] = info
                log.info("%s/%s: %s rows (%s s)", name, key, f"{info['rows']:,}", info["seconds"])
            else:
                batch["partitions_failed"] += 1
                batch["errors"][key] = info["error"]
                manifest["partitions"].setdefault(key, {}).update(info)
                log.warning("%s/%s FAILED: %s", name, key, info["error"][:200])
            write_manifest(name, manifest)

    batch["rows_total_in_raw"] = sum(p.get("rows", 0) for p in manifest["partitions"].values()
                                     if p.get("status") == "COMPLETE")
    batch["status"] = ("FAILED" if batch["partitions_failed"] == len(parts) and parts else
                       "PARTIAL" if batch["partitions_failed"] else
                       "UP_TO_DATE" if batch["partitions_fetched"] == 0 else "SUCCESS")
    batch["completed_at_utc"] = now_utc()
    batch["duration_seconds"] = round(time.time() - t0, 1)
    record_batch(batch)
    return batch


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="GeoPulse multi-source ingestion")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dataset", action="append")
    g.add_argument("--all", action="store_true")
    g.add_argument("--list", action="store_true")
    ap.add_argument("--force", action="store_true", help="re-download partitions even if unchanged")
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    config.ensure_dirs()
    reg = load_registry()
    if args.list:
        for name, spec in reg["datasets"].items():
            print(f"{name:<36} {spec['data_origin']:<10} {spec['category']:<12} {spec['connector']}")
        return 0
    names = list(reg["datasets"]) if args.all else args.dataset
    unknown = [n for n in names if n not in reg["datasets"]]
    if unknown:
        print(f"unknown dataset(s): {unknown}", file=sys.stderr)
        return 2
    worst = 0
    for name in names:
        b = ingest_dataset(name, reg["datasets"][name], reg["period"], force=args.force, workers=args.workers)
        print(f"{name:<36} {b['status']:<10} fetched={b['partitions_fetched']} skipped={b['partitions_skipped']} "
              f"failed={b['partitions_failed']} rows={b['rows_fetched']:,} ({b.get('duration_seconds', 0)} s)")
        worst = max(worst, {"SUCCESS": 0, "UP_TO_DATE": 0, "SKIPPED": 0, "PARTIAL": 1}.get(b["status"], 2))
    return worst


if __name__ == "__main__":
    sys.exit(main())
