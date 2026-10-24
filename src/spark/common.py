"""Shared helpers for GeoPulse Spark jobs (session factory and run reports)."""

from __future__ import annotations

import json
import time
import traceback
from datetime import datetime, timezone

from src import config


def get_spark(app_name: str):
    """Local SparkSession. Run inside the `spark` container: spark-submit <job>.py"""
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", config.SOURCE_TIMEZONE)
             .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class RunReport:
    """Collects job facts and writes outputs/reports/<name>.json (also on failure)."""

    def __init__(self, name: str, job: str):
        config.ensure_dirs()
        self.path = config.REPORTS_DIR / f"{name}.json"
        self.t0 = time.time()
        self.data: dict = {"job": job, "status": "RUNNING", "started_at_utc": now_utc()}

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.data["duration_seconds"] = round(time.time() - self.t0, 1)
        self.data["completed_at_utc"] = now_utc()
        if exc is not None:
            self.data["status"] = "FAILED"
            self.data["error"] = f"{exc_type.__name__}: {exc}"
            self.data["traceback"] = traceback.format_exc()[-3000:]
        else:
            self.data["status"] = "SUCCESS"
        self.path.write_text(json.dumps(self.data, indent=2, default=str), encoding="utf-8")
        print(f"[{self.data['status']}] report -> {config.rel(self.path)}")
        return False  # re-raise failures so spark-submit exits non-zero
