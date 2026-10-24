#!/usr/bin/env python
"""
GeoPulse - root ETL command.

Usage:
    python run_etl.py                 # inspect + clean all five CSVs
    python run_etl.py --skip-inspection

Exit codes: 0 = SUCCESS, 1 = PARTIAL (an input file missing/empty), 2 = FAILED.
"""

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.etl.pipeline import run_etl_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description="GeoPulse ETL pipeline")
    parser.add_argument("--skip-inspection", action="store_true",
                        help="do not re-profile the raw files before cleaning")
    args = parser.parse_args()
    try:
        summary = run_etl_pipeline(skip_inspection=args.skip_inspection)
    except Exception as exc:  # unexpected orchestration error
        print(f"\n>>> GeoPulse ETL: FAILED - {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    print()
    for name, step in summary["steps"].items():
        rows = step.get("output_rows", step.get("events_written", ""))
        print(f"  {name:<14} {step['status']:<14} {rows if rows != '' else ''}")
    print(f"\n>>> GeoPulse ETL: {summary['status']} in {summary['duration_seconds']}s "
          f"(log: {summary['log_file']})")
    for step, err in summary.get("errors", {}).items():
        print(f"    ! {step}: {err}", file=sys.stderr)
    return {"SUCCESS": 0, "PARTIAL": 1}.get(summary["status"], 2)


if __name__ == "__main__":
    sys.exit(main())
