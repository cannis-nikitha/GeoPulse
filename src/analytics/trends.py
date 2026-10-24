"""
Historical trend analysis on precomputed aggregates (mv_borough_day_panel, mv_nta_month, mv_hour_weekday).

* Time series by day/week/month/year with observation counts and coverage.
* Period comparison with a % change only when the baseline is valid (enough observations, non-zero).
* Rankings of areas by incidents, density or pollution.
* Trend detection per NTA: Mann-Kendall (Kendall's tau vs time) + Theil-Sen slope on monthly counts.
* Recurring patterns: hour x weekday profile.
Missing data stays missing (null); a zero is reported only where the incident series covers the period.
"""

from __future__ import annotations

import numpy as np
from scipy import stats

from src.analytics.spatial import QueryError
from src.db.conn import fetch_all, fetch_one

PANEL_METRICS = {"incidents": ("sum", "incidents", None), "casualty_incidents": ("sum", "casualty_incidents", None),
                 "fatal_incidents": ("sum", "fatal_incidents", None), "precip_mm": ("sum", "precip_mm", "weather_hours"),
                 "temp_c": ("avg", "temp_c", "weather_hours"), "speed_kmh": ("avg", "speed_kmh", "speed_hours"),
                 "pm25": ("avg", "pm25", "pm25_hours"), "no2_ppb": ("avg", "no2_ppb", "no2_hours")}
GRANULARITY = ("day", "week", "month", "year")


def _metric(metric: str):
    if metric not in PANEL_METRICS:
        raise QueryError(f"metric must be one of {sorted(PANEL_METRICS)}")
    return PANEL_METRICS[metric]


def time_series(metric: str = "incidents", granularity: str = "month", borough: str | None = None,
                date_from=None, date_to=None) -> dict:
    if granularity not in GRANULARITY:
        raise QueryError(f"granularity must be one of {GRANULARITY}")
    agg, col, obs = _metric(metric)
    value = f"{agg}({col})" if agg == "avg" else f"CASE WHEN count({col}) = 0 THEN NULL ELSE sum({col}) END"
    obs_sql = f"sum({obs})" if obs else "count(*) * 24"
    rows = fetch_all(f"""
        SELECT date_trunc(%(g)s, day)::date AS period, round(({value})::numeric, 3) AS value,
               count({col}) AS days_with_data, count(*) AS days_in_period, {obs_sql} AS observation_hours
        FROM mv_borough_day_panel
        WHERE (%(b)s::text IS NULL OR borough = %(b)s)
          AND (%(f)s::date IS NULL OR day >= %(f)s::date) AND (%(t)s::date IS NULL OR day <= %(t)s::date)
        GROUP BY 1 ORDER BY 1""", {"g": granularity, "b": borough, "f": date_from, "t": date_to})
    for r in rows:
        r["coverage"] = round(r["days_with_data"] / r["days_in_period"], 3) if r["days_in_period"] else 0
    return {"metric": metric, "granularity": granularity, "borough": borough or "all boroughs", "items": rows,
            "note": "value is null where the source has no data; incidents are confirmed zeros within coverage"}


def compare_periods(metric: str, a_from, a_to, b_from, b_to, borough: str | None = None,
                    min_days: int = 7) -> dict:
    agg, col, _ = _metric(metric)

    def one(f, t):
        # aggregate boroughs per calendar day first, so "per day" means per city (or borough) day
        return fetch_one(f"""SELECT {agg}(v) AS value, count(v) AS days_with_data, count(*) AS days, avg(v) AS per_day
                             FROM (SELECT day, {agg}({col}) AS v FROM mv_borough_day_panel
                                   WHERE day BETWEEN %(f)s AND %(t)s AND (%(b)s::text IS NULL OR borough = %(b)s)
                                   GROUP BY day) d""", {"f": f, "t": t, "b": borough})
    a, b = one(a_from, a_to), one(b_from, b_to)
    out = {"metric": metric, "borough": borough or "all boroughs", "baseline": {"from": str(a_from), "to": str(a_to), **a},
           "comparison": {"from": str(b_from), "to": str(b_to), **b}, "pct_change_per_day": None}
    if (a["days_with_data"] or 0) < min_days or (b["days_with_data"] or 0) < min_days:
        out["reason"] = f"each period needs at least {min_days} days with data"
    elif not a["per_day"]:
        out["reason"] = "baseline is zero - percentage change undefined"
    else:
        out["pct_change_per_day"] = round(100 * (float(b["per_day"]) / float(a["per_day"]) - 1), 2)
    return out


def rankings(metric: str = "incidents_per_km2", date_from=None, date_to=None, top: int = 10,
             area_type: str = "nta") -> list[dict]:
    if area_type == "borough":
        col = {"incidents": "sum(incidents)", "pm25": "avg(pm25)", "speed_kmh": "avg(speed_kmh)",
               "incidents_per_km2": "sum(incidents) / max(a.area_km2)"}.get(metric)
        if not col:
            raise QueryError("borough metric must be incidents, incidents_per_km2, pm25 or speed_kmh")
        return fetch_all(f"""SELECT p.borough AS area, round(({col})::numeric, 3) AS value, count(*) AS days
                             FROM mv_borough_day_panel p JOIN areas a ON a.area_type = 'borough' AND a.name = p.borough
                             WHERE (%(f)s::date IS NULL OR day >= %(f)s::date) AND (%(t)s::date IS NULL OR day <= %(t)s::date)
                             GROUP BY p.borough ORDER BY 2 DESC NULLS LAST LIMIT %(n)s""",
                         {"f": date_from, "t": date_to, "n": top})
    col = {"incidents": "sum(incidents)", "casualty_incidents": "sum(casualty_incidents)",
           "incidents_per_km2": "sum(incidents) / nullif(max(area_km2), 0)"}.get(metric)
    if not col:
        raise QueryError("nta metric must be incidents, casualty_incidents or incidents_per_km2")
    return fetch_all(f"""SELECT area_id, name, borough, round(({col})::numeric, 2) AS value, count(*) AS months
                         FROM mv_nta_month
                         WHERE (%(f)s::date IS NULL OR month >= date_trunc('month', %(f)s::date))
                           AND (%(t)s::date IS NULL OR month <= %(t)s::date)
                         GROUP BY area_id, name, borough ORDER BY 4 DESC NULLS LAST LIMIT %(n)s""",
                     {"f": date_from, "t": date_to, "n": top})


def increasing_areas(date_from="2021-01-01", date_to="2023-12-31", alpha: float = 0.05, min_total: int = 100,
                     top: int = 15) -> dict:
    """Mann-Kendall trend test per NTA on monthly incident counts; Theil-Sen slope (incidents/month)."""
    rows = fetch_all("""SELECT area_id, name, borough, month, incidents FROM mv_nta_month
                        WHERE month BETWEEN date_trunc('month', %(f)s::date) AND %(t)s::date
                        ORDER BY area_id, month""", {"f": date_from, "t": date_to})
    series: dict[str, dict] = {}
    for r in rows:
        s = series.setdefault(r["area_id"], {"name": r["name"], "borough": r["borough"], "y": []})
        s["y"].append(int(r["incidents"]))
    tested, out = 0, []
    for aid, s in series.items():
        y = np.array(s["y"], dtype=float)
        if y.sum() < min_total or len(y) < 12:
            continue
        tested += 1
        x = np.arange(len(y))
        tau, p = stats.kendalltau(x, y)
        slope = stats.theilslopes(y, x)[0]
        if p < alpha and tau > 0:
            out.append({"area_id": aid, "name": s["name"], "borough": s["borough"], "kendall_tau": round(float(tau), 3),
                        "p_value": float(f"{p:.3g}"), "theil_sen_slope_per_month": round(float(slope), 3),
                        "first_12m": int(y[:12].sum()), "last_12m": int(y[-12:].sum()), "months": len(y)})
    out.sort(key=lambda r: r["p_value"])
    return {"period": {"from": date_from, "to": date_to}, "areas_tested": tested, "alpha": alpha,
            "expected_false_positives": round(tested * alpha / 2, 1), "items": out[:top],
            "note": ("Mann-Kendall test per area at the given alpha without multiple-testing correction: "
                     "about alpha/2 of tested areas would show a 'significant increase' by chance alone. "
                     "Default period starts in 2021 to avoid the 2020 lockdown dip.")}


def hour_weekday_profile(borough: str | None = None) -> dict:
    rows = fetch_all("""SELECT dow, hour, sum(incidents) AS incidents, sum(casualty_incidents) AS casualty_incidents
                        FROM mv_hour_weekday WHERE (%(b)s::text IS NULL OR borough = %(b)s)
                        GROUP BY dow, hour ORDER BY dow, hour""", {"b": borough})
    total = sum(r["incidents"] for r in rows) or 1
    for r in rows:
        r["share"] = round(r["incidents"] / total, 5)
    peak = max(rows, key=lambda r: r["incidents"]) if rows else None
    return {"borough": borough or "all boroughs", "items": rows, "peak": peak,
            "dow": "ISO weekday (1 = Monday)", "hour": "local NYC hour"}
