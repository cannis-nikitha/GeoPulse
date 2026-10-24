#!/usr/bin/env python
"""
GeoPulse - Root ETL Execution Script
Usage:
    python run_etl.py
"""

import sys
import os
from pathlib import Path

# Add root directory to sys.path
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.etl.pipeline import run_etl_pipeline


def main():
    try:
        summary = run_etl_pipeline()
        if summary.get("status") == "SUCCESS":
            print("\n>>> GeoPulse ETL: SUCCESS. All targets generated cleanly.")
            sys.exit(0)
        else:
            print(f"\n>>> GeoPulse ETL: COMPLETED WITH WARNINGS: {summary.get('status')}")
            sys.exit(1)
    except Exception as e:
        print(f"\n[ERROR] GeoPulse ETL execution failed: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        sys.exit(2)


if __name__ == "__main__":
    main()
