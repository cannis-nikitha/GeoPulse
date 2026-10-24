"""
GeoPulse HBase verification: create tables, write a REAL observation from the
cleaned dataset, read it back by key, prefix-scan newest-first, and record the
outcome in outputs/reports/hbase_verification.json.

Usage:  python -m src.storage.hbase_verify          (HBase must be running: docker compose --profile legacy up -d)

Equivalent manual check in the HBase shell:
    docker compose exec hbase hbase shell
    > list
    > describe 'air_quality'
    > scan 'air_quality', {ROWPREFIXFILTER => 'CITY#DELHI#', LIMIT => 3}
    > count 'air_quality_windows'
"""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd

from src import config
from src.storage.hbase_adapter import OBS_TABLE, WINDOW_TABLE, HBaseAdapter
from src.storage.hbase_schema import row_key
from src.streaming.event_schema import build_event, validate_event

OUT = config.REPORTS_DIR / "hbase_verification.json"


def sample_events(n: int = 3) -> list[dict]:
    """The latest n valid Delhi hourly observations from the cleaned dataset."""
    df = pd.read_parquet(config.CITY_HOUR_PARQUET, filters=[("City", "==", "Delhi")])
    events = []
    for rec in df.sort_values("Datetime", ascending=False).to_dict("records"):
        e = build_event(rec, "city_hour")
        if validate_event(e)[0]:
            events.append(e)
        if len(events) == n:
            break
    return events


def verify() -> dict:
    report: dict = {"started_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "host": f"{config.HBASE_HOST}:{config.HBASE_THRIFT_PORT}", "steps": []}
    t0 = time.time()
    try:
        with HBaseAdapter() as hb:
            created = hb.ensure_tables()
            report["steps"].append({"step": "ensure_tables", "created": created, "tables": hb.list_tables()})
            events = sample_events()
            written = hb.put_events(events)
            report["steps"].append({"step": "put", "rows": written,
                                    "row_keys": [row_key(e["source_type"], e["entity_id"], e["observed_at"])
                                                 for e in events]})
            key = report["steps"][-1]["row_keys"][0]
            got = hb.get(OBS_TABLE, key)
            assert got is not None, "get() returned nothing for a key just written"
            assert float(got["aqi"]) == float(events[0]["aqi"]), "value read back differs from value written"
            report["steps"].append({"step": "get", "row_key": key, "record": got})
            scanned = hb.scan_latest(OBS_TABLE, "CITY", "Delhi", limit=3)
            ordered = [r["epoch_ms"] for r in scanned]
            assert ordered == sorted(ordered, reverse=True), "prefix scan is not newest-first"
            report["steps"].append({"step": "scan_latest", "rows": len(scanned),
                                    "observed_at": [r.get("observed_at") for r in scanned]})
            report["row_counts"] = {OBS_TABLE: hb.count_rows(OBS_TABLE), WINDOW_TABLE: hb.count_rows(WINDOW_TABLE)}
        report["status"] = "SUCCESS"
    except Exception as exc:
        report["status"] = "FAILED"
        report["error"] = f"{type(exc).__name__}: {exc}"
    report["completed_at_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    report["duration_seconds"] = round(time.time() - t0, 2)
    config.ensure_dirs()
    OUT.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return report


if __name__ == "__main__":
    r = verify()
    print(json.dumps({k: r[k] for k in ("status", "host", "row_counts", "error") if k in r}, indent=2))
    sys.exit(0 if r["status"] == "SUCCESS" else 1)
