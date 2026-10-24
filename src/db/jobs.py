"""Mirror ingestion batches and ETL jobs into PostGIS (the JSONL files remain the offline record)."""

from __future__ import annotations

import json
from pathlib import Path

from psycopg.types.json import Jsonb

from src import config
from src.db.conn import direct_conn


def upsert_ingestion_batch(b: dict) -> None:
    with direct_conn(autocommit=True) as conn, conn.transaction():
        conn.execute("""
            INSERT INTO ingestion_batches (batch_id, dataset, title, category, data_origin, publisher, license,
                source_url, status, partitions_total, partitions_fetched, partitions_skipped, partitions_failed,
                rows_fetched, rows_total_in_raw, errors, started_at, completed_at, duration_seconds)
            VALUES (%(batch_id)s, %(dataset)s, %(title)s, %(category)s, %(data_origin)s, %(publisher)s, %(license)s,
                %(source_url)s, %(status)s, %(partitions_total)s, %(partitions_fetched)s, %(partitions_skipped)s,
                %(partitions_failed)s, %(rows_fetched)s, %(rows_total_in_raw)s, %(errors)s, %(started_at_utc)s,
                %(completed_at_utc)s, %(duration_seconds)s)
            ON CONFLICT (batch_id) DO UPDATE SET status = EXCLUDED.status, completed_at = EXCLUDED.completed_at""",
                     {**{k: b.get(k) for k in ("rows_total_in_raw", "completed_at_utc", "duration_seconds")}, **b,
                      "errors": Jsonb(b.get("errors") or {})})


def upsert_etl_job(job: dict) -> None:
    with direct_conn(autocommit=True) as conn, conn.transaction():
        conn.execute("""
            INSERT INTO etl_jobs (job_id, job_type, status, started_at, completed_at, duration_seconds, totals,
                partitions_processed, partitions_failed, partitions_skipped, errors)
            VALUES (%(job_id)s, %(job_type)s, %(status)s, %(started_at_utc)s, %(completed_at_utc)s,
                %(duration_seconds)s, %(totals)s, %(partitions_processed)s, %(partitions_failed)s,
                %(partitions_skipped)s, %(errors)s)
            ON CONFLICT (job_id) DO UPDATE SET status = EXCLUDED.status""",
                     {**job, "totals": Jsonb(job.get("totals")), "errors": Jsonb(job.get("errors"))})
        for p in job.get("partitions", []):
            if p.get("status") not in ("SUCCESS", "FAILED"):
                continue
            conn.execute("""
                INSERT INTO etl_job_steps (job_id, dataset, partition, table_name, status, input_rows, accepted,
                    rejected, review, duplicates, reasons, steps, seconds, error)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING""",
                         (job["job_id"], p["dataset"], p["partition"], p.get("table"), p["status"], p.get("input"),
                          p.get("accepted"), p.get("rejected"), p.get("review"), p.get("duplicates"),
                          Jsonb(p.get("reasons")), Jsonb(p.get("steps")), p.get("seconds"), p.get("error")))


def backfill_from_jsonl() -> dict:
    """Load job records that were written while the database was down (idempotent)."""
    jobs_dir = config.OUTPUTS_DIR / "jobs"
    n_b = n_j = 0
    path = jobs_dir / "ingestion_batches.jsonl"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                upsert_ingestion_batch(json.loads(line))
                n_b += 1
    for p in sorted(jobs_dir.glob("etl_*.json")):
        upsert_etl_job(json.loads(p.read_text(encoding="utf-8")))
        n_j += 1
    return {"ingestion_batches": n_b, "etl_jobs": n_j}
