"""Refresh the analytical materialised views (run after each load).  python -m src.analytics.views"""

from __future__ import annotations

import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.db.conn import direct_conn

VIEWS = ("mv_borough_day_panel", "mv_nta_month", "mv_hour_weekday")


def refresh() -> dict:
    out = {}
    with direct_conn(autocommit=True) as conn:
        for v in VIEWS:
            t0 = time.time()
            conn.execute(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {v}")
            out[v] = round(time.time() - t0, 2)
    return out


if __name__ == "__main__":
    print(refresh())
