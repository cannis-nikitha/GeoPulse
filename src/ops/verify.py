"""
Verify the GeoPulse environment: Python, packages, services and loaded data.

    python -m src.ops.verify            # exit 0 = core (Python packages + PostGIS) OK; 1 otherwise
"""

from __future__ import annotations

import platform
import re
import sys
from importlib import metadata
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config

TABLES = ["areas", "incidents", "facilities", "road_links", "congestion_link_daily", "congestion_borough_hourly",
          "weather_hourly", "aq_stations", "aq_hourly", "stream_events", "alerts", "spark_jobs", "benchmark_runs",
          "ml_models", "nlq_log"]


def check_packages() -> list[tuple[str, str, bool]]:
    out = []
    for line in (PROJECT_ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines():
        line = line.split("#")[0].strip()
        if not line:
            continue
        name = re.split(r"[<>=\[ ]", line, maxsplit=1)[0]
        try:
            out.append((name, metadata.version(name), True))
        except metadata.PackageNotFoundError:
            out.append((name, "MISSING", False))
    return out


def main() -> int:
    ok = True
    print(f"Python {platform.python_version()} ({sys.executable})")
    if sys.version_info < (3, 11):
        print("  ! Python 3.11+ is required")
        ok = False
    print("\nPackages (requirements.txt)")
    for name, ver, good in check_packages():
        print(f"  {'OK ' if good else 'XX '} {name:<20} {ver}")
        ok &= good
    print("\nServices")
    from src.api.routers.health import dependencies

    deps = dependencies()["dependencies"]
    for name, d in deps.items():
        print(f"  {d['status']:<5} {name:<16} {str(d['detail'])[:90]}")
    ok &= deps["postgis"]["status"] == "up"
    print("\nData loaded in PostGIS")
    try:
        from src.db.conn import direct_conn

        with direct_conn() as conn:
            for t in TABLES:
                try:
                    n = conn.execute(f"SELECT count(*) AS n FROM {t}").fetchone()["n"]
                    print(f"  {t:<28} {n:>12,}")
                except Exception:
                    conn.rollback()
                    print(f"  {t:<28} {'(missing)':>12}")
    except Exception as exc:
        print(f"  database unavailable: {exc}")
    raw = config.LAKE_DIR / "raw"
    print(f"\nRaw lake datasets: {sorted(p.name for p in raw.iterdir()) if raw.exists() else 'none'}")
    print(f"\nRESULT: {'CORE OK' if ok else 'CORE NOT READY'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
