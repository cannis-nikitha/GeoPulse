"""Record the outcome of every full pytest session for the dashboard's requirement matrix."""

import importlib.util
import json
from datetime import datetime, timezone

from src import config

_counts = {"passed": 0, "failed": 0, "skipped": 0, "error": 0}


def pytest_runtest_logreport(report):
    if report.when == "call" or (report.when == "setup" and report.outcome != "passed"):
        key = {"passed": "passed", "failed": "failed" if report.when == "call" else "error",
               "skipped": "skipped"}[report.outcome]
        _counts[key] += 1


def pytest_sessionfinish(session, exitstatus):
    if session.config.option.collectonly or getattr(session.config.option, "keyword", ""):
        return
    config.ensure_dirs()
    # host (Windows, no PySpark) and Spark-container runs are recorded separately
    name = "pytest_spark_summary.json" if importlib.util.find_spec("pyspark") else "pytest_summary.json"
    (config.REPORTS_DIR / name).write_text(json.dumps({
        "completed_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "exit_status": int(exitstatus), "status": "SUCCESS" if int(exitstatus) == 0 else "FAILED",
        **_counts, "collected": session.testscollected,
    }, indent=2), encoding="utf-8")
