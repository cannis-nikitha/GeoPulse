"""
Compute per-neighbourhood incident baselines used by the incident_surge alert rule.

    python -m src.streaming.baselines

For each NTA: mean and standard deviation of incidents per hour over the whole loaded period,
counting hours with zero incidents (mean = N / H, var = Σn² / H − mean²). The consumer scales
these to the configured window (mean·W, sd·√W) - a Poisson-style approximation, documented in
config/alert_rules.yaml. The period includes the 2020 COVID-19 lockdown, which lowers baselines.
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.db.conn import direct_conn

SQL = """
WITH span AS (SELECT min(occurred_at) AS t0, max(occurred_at) AS t1,
                     extract(epoch FROM max(occurred_at) - min(occurred_at)) / 3600.0 AS hours FROM incidents),
per_hour AS (SELECT nta_id, date_trunc('hour', occurred_at) AS h, count(*) AS n
             FROM incidents WHERE nta_id IS NOT NULL GROUP BY 1, 2)
INSERT INTO incident_baselines (area_id, mean_per_hour, sd_per_hour, hours, incidents, period_start, period_end, method)
SELECT p.nta_id, sum(n) / s.hours,
       sqrt(greatest(sum(n * n) / s.hours - power(sum(n) / s.hours, 2), 0)),
       s.hours::bigint, sum(n), s.t0, s.t1, 'hourly counts incl. zero hours over the loaded period'
FROM per_hour p CROSS JOIN span s GROUP BY p.nta_id, s.hours, s.t0, s.t1
ON CONFLICT (area_id) DO UPDATE SET mean_per_hour = EXCLUDED.mean_per_hour, sd_per_hour = EXCLUDED.sd_per_hour,
    hours = EXCLUDED.hours, incidents = EXCLUDED.incidents, period_start = EXCLUDED.period_start,
    period_end = EXCLUDED.period_end, computed_at = now()
"""


def compute() -> int:
    with direct_conn(autocommit=True) as conn:
        return conn.execute(SQL).rowcount


if __name__ == "__main__":
    print(f"baselines computed for {compute()} areas")
