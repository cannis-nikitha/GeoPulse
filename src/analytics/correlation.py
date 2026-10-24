"""
Multi-source spatial and temporal correlation (PostGIS aggregation + SciPy statistics).

Unit of analysis: borough x day (mv_borough_day_panel) or borough x hour (computed on the fly).
Each metric keeps its own observation count; pairs where either side is missing are dropped and
reported (coverage). Correlation is association, never causation: every response says so.
"""

from __future__ import annotations

import math

import numpy as np
from scipy import stats

from src.analytics.spatial import QueryError
from src.db.conn import fetch_all

DAY_METRICS = {
    "incidents": "incidents", "casualty_incidents": "casualty_incidents", "precip_mm": "precip_mm",
    "temp_c": "temp_c", "snow_cm": "snow_cm", "speed_kmh": "speed_kmh", "pm25": "pm25", "no2_ppb": "no2_ppb",
}
CAUSATION_NOTE = ("Correlation measures association only. It does not show that one variable causes the other; "
                  "season, day of week, traffic volume and reporting practice can drive both.")
MIN_N = 30


def _ci(r: float, n: int, method: str) -> tuple[float | None, float | None]:
    if n <= 3 or abs(r) >= 1:
        return None, None
    se = 1 / math.sqrt(n - 3) * (math.sqrt(1.06) if method == "spearman" else 1.0)   # Fieller et al. for Spearman
    z = math.atanh(r)
    return round(math.tanh(z - 1.96 * se), 4), round(math.tanh(z + 1.96 * se), 4)


def _panel(x: str, y: str, borough: str | None, date_from, date_to) -> list[dict]:
    for m in (x, y):
        if m not in DAY_METRICS:
            raise QueryError(f"metric must be one of {sorted(DAY_METRICS)}")
    return fetch_all(f"""SELECT borough, day, {DAY_METRICS[x]} AS x, {DAY_METRICS[y]} AS y
                         FROM mv_borough_day_panel
                         WHERE (%(b)s::text IS NULL OR borough = %(b)s)
                           AND (%(f)s::date IS NULL OR day >= %(f)s::date)
                           AND (%(t)s::date IS NULL OR day <= %(t)s::date)""",
                     {"b": borough, "f": date_from, "t": date_to})


def correlate(x: str, y: str, borough: str | None = None, date_from=None, date_to=None,
              method: str = "spearman", min_n: int = MIN_N) -> dict:
    if method not in ("pearson", "spearman"):
        raise QueryError("method must be pearson or spearman")
    rows = _panel(x, y, borough, date_from, date_to)
    total = len(rows)
    pairs = [(float(r["x"]), float(r["y"])) for r in rows if r["x"] is not None and r["y"] is not None]
    n = len(pairs)
    out = {"x": x, "y": y, "unit": "borough-day", "borough": borough or "all boroughs (pooled)", "method": method,
           "rows_in_period": total, "n_pairs": n, "coverage": round(n / total, 4) if total else 0.0,
           "period": {"from": str(min((r["day"] for r in rows), default="")),
                      "to": str(max((r["day"] for r in rows), default=""))},
           "note": CAUSATION_NOTE, "checks": []}
    if n < min_n:
        out.update(status="INSUFFICIENT_DATA", r=None, p_value=None, ci95=None)
        out["checks"].append(f"only {n} paired observations (< {min_n}); no coefficient reported")
        return out
    a = np.array(pairs)
    if np.std(a[:, 0]) == 0 or np.std(a[:, 1]) == 0:
        out.update(status="CONSTANT_INPUT", r=None, p_value=None, ci95=None)
        out["checks"].append("one variable is constant in this selection")
        return out
    res = stats.spearmanr(a[:, 0], a[:, 1]) if method == "spearman" else stats.pearsonr(a[:, 0], a[:, 1])
    r, p = float(res[0]), float(res[1])
    out.update(status="OK", r=round(r, 4), p_value=float(f"{p:.3g}"), ci95=_ci(r, n, method),
               strength=("negligible" if abs(r) < 0.1 else "weak" if abs(r) < 0.3 else
                         "moderate" if abs(r) < 0.5 else "strong"))
    if out["coverage"] < 0.8:
        out["checks"].append(f"only {out['coverage']:.0%} of borough-days have both variables - interpret with care")
    if borough is None:
        out["checks"].append("pooled across boroughs: between-borough differences contribute to the coefficient")
    return out


def rainfall_vs_incidents(borough: str | None = None, date_from=None, date_to=None, wet_mm: float = 5.0) -> dict:
    """Compare incidents on wet days (>= wet_mm) vs dry days (< 0.1 mm) within each borough (Mann-Whitney U)."""
    rows = _panel("precip_mm", "incidents", borough, date_from, date_to)
    out = {"definition": f"wet day: precipitation >= {wet_mm} mm; dry day: < 0.1 mm (borough grid point, Open-Meteo)",
           "note": CAUSATION_NOTE, "boroughs": []}
    by: dict[str, list] = {}
    for r in rows:
        if r["x"] is not None:
            by.setdefault(r["borough"], []).append((float(r["x"]), int(r["y"])))
    for b, vals in sorted(by.items()):
        wet = [v for p, v in vals if p >= wet_mm]
        dry = [v for p, v in vals if p < 0.1]
        item = {"borough": b, "wet_days": len(wet), "dry_days": len(dry),
                "mean_incidents_wet": round(float(np.mean(wet)), 2) if wet else None,
                "mean_incidents_dry": round(float(np.mean(dry)), 2) if dry else None}
        if len(wet) >= MIN_N and len(dry) >= MIN_N:
            u = stats.mannwhitneyu(wet, dry, alternative="two-sided")
            item.update(pct_difference=round(100 * (item["mean_incidents_wet"] / item["mean_incidents_dry"] - 1), 1),
                        mann_whitney_p=float(f"{u.pvalue:.3g}"))
        else:
            item["check"] = f"fewer than {MIN_N} wet or dry days - no test"
        out["boroughs"].append(item)
    return out


def overlap_conditions(top: int = 20, quantile: float = 0.75) -> dict:
    """
    Neighbourhoods where several adverse conditions overlap. Per NTA:
      incident density (incidents/km²), nearest PM2.5 station mean (KNN, distance reported),
      nearest congestion link mean speed (KNN, distance reported).
    Score = number of conditions in the city's worst quartile (high density, high PM2.5, low speed).
    """
    rows = fetch_all("""
        WITH dens AS (SELECT area_id, name, borough, geom, area_km2,
                             (SELECT count(*) FROM incidents i WHERE i.nta_id = a.area_id) / nullif(area_km2, 0) AS dens
                      FROM areas a WHERE area_type = 'nta'),
             pm AS (SELECT station_id, avg(value) AS pm25, count(*) AS n FROM aq_hourly WHERE parameter = 'pm25'
                    GROUP BY station_id),
             sp AS (SELECT link_id, avg(avg_speed_kmh) AS speed, count(*) AS n FROM congestion_link_daily GROUP BY link_id)
        SELECT d.area_id, d.name, d.borough, round(d.dens::numeric, 1) AS incidents_per_km2,
               st.pm25, st.station_id, st.station_km, lk.speed_kmh, lk.link_id, lk.link_km
        FROM dens d
        LEFT JOIN LATERAL (SELECT s.station_id, round(pm.pm25::numeric, 2) AS pm25,
                                  round((ST_Distance(s.geom::geography, ST_Centroid(d.geom)::geography) / 1000)::numeric, 2) AS station_km
                           FROM aq_stations s JOIN pm USING (station_id)
                           ORDER BY s.geom <-> ST_Centroid(d.geom) LIMIT 1) st ON true
        LEFT JOIN LATERAL (SELECT r.link_id, round(sp.speed::numeric, 1) AS speed_kmh,
                                  round((ST_Distance(r.geom::geography, ST_Centroid(d.geom)::geography) / 1000)::numeric, 2) AS link_km
                           FROM road_links r JOIN sp USING (link_id)
                           ORDER BY r.geom <-> ST_Centroid(d.geom) LIMIT 1) lk ON true""")
    def q(vals, qq):
        v = [float(x) for x in vals if x is not None]
        return float(np.quantile(v, qq)) if v else None
    d_hi = q([r["incidents_per_km2"] for r in rows], quantile)
    pm_hi = q([r["pm25"] for r in rows], quantile)
    sp_lo = q([r["speed_kmh"] for r in rows], 1 - quantile)
    for r in rows:
        flags = []
        if r["incidents_per_km2"] is not None and float(r["incidents_per_km2"]) >= d_hi:
            flags.append("high incident density")
        if r["pm25"] is not None and pm_hi is not None and float(r["pm25"]) >= pm_hi:
            flags.append("high PM2.5 (nearest station)")
        if r["speed_kmh"] is not None and sp_lo is not None and float(r["speed_kmh"]) <= sp_lo:
            flags.append("low traffic speed (nearest sensor link)")
        r["conditions"], r["score"] = flags, len(flags)
    rows.sort(key=lambda r: (-r["score"], -(float(r["incidents_per_km2"] or 0))))
    return {"method": "count of adverse conditions in the city's worst quartile; PM2.5 and speed are taken from the "
                      "nearest station / sensor link (distances reported) and are proxies for the whole area",
            "thresholds": {"incidents_per_km2_min": d_hi, "pm25_min": pm_hi, "speed_kmh_max": sp_lo},
            "note": CAUSATION_NOTE, "items": rows[:top]}
