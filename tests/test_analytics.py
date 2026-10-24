"""Correlation, trend and risk-model tests (DB-backed ones skip when PostGIS is unavailable)."""

from datetime import date

import numpy as np
import pandas as pd
import pytest

from src.analytics import correlation as corr
from src.analytics import trends
from src.analytics.spatial import QueryError
from src.ml import hotspot_risk as hr

try:
    from src.db.conn import fetch_one
    _db = fetch_one("SELECT count(*) AS n FROM mv_borough_day_panel")["n"] > 0
except Exception:
    _db = False
needs_db = pytest.mark.skipif(not _db, reason="PostGIS views not available")


def test_fisher_ci_contains_r_and_narrows_with_n():
    lo1, hi1 = corr._ci(0.3, 50, "pearson")
    lo2, hi2 = corr._ci(0.3, 5000, "pearson")
    assert lo1 < 0.3 < hi1 and (hi2 - lo2) < (hi1 - lo1)
    assert corr._ci(1.0, 50, "pearson") == (None, None)


def test_invalid_metric_rejected():
    with pytest.raises(QueryError):
        corr._panel("bananas", "incidents", None, None, None)
    with pytest.raises(QueryError):
        trends.time_series("incidents", "fortnight")


@needs_db
def test_correlation_reports_n_coverage_and_note():
    r = corr.correlate("precip_mm", "incidents", borough="Brooklyn")
    assert r["status"] == "OK" and r["n_pairs"] > 1000 and 0 <= r["coverage"] <= 1
    assert "causes" in r["note"] and r["ci95"][0] <= r["r"] <= r["ci95"][1]


@needs_db
def test_insufficient_sample_returns_no_coefficient():
    r = corr.correlate("precip_mm", "incidents", borough="Bronx", date_from=date(2023, 1, 1),
                       date_to=date(2023, 1, 10))
    assert r["status"] == "INSUFFICIENT_DATA" and r["r"] is None


@needs_db
def test_compare_periods_requires_valid_baseline():
    ok = trends.compare_periods("incidents", "2019-01-01", "2019-12-31", "2023-01-01", "2023-12-31")
    assert ok["pct_change_per_day"] is not None and ok["baseline"]["days"] == 365
    short = trends.compare_periods("incidents", "2019-01-01", "2019-01-03", "2023-01-01", "2023-12-31")
    assert short["pct_change_per_day"] is None and "at least" in short["reason"]


@needs_db
def test_missing_pollution_is_null_not_zero():
    ts = trends.time_series("pm25", "year")["items"]
    assert all(r["value"] is None or float(r["value"]) > 0 for r in ts)


def test_risk_features_use_only_past_days():
    days = pd.date_range("2021-01-01", periods=400, freq="D").date
    n = np.arange(400) % 5
    df = pd.DataFrame({"area_id": "NTA-X", "day": days, "n": n, "borough": "Queens", "area_km2": 1.0,
                       "precip_mm": 0.0, "temp_c": 10.0, "snow_cm": 0.0, "speed_kmh": 30.0})
    f = hr.build_features(df)
    i = 399
    assert f.loc[i, "lag1"] == n[i - 1]
    assert f.loc[i, "mean7"] == pytest.approx(n[i - 7:i].mean())
    assert f.loc[i, "threshold"] == pytest.approx(max(np.quantile(n[i - 365:i], 0.9), 1.0))
    # changing today's count must not change today's features or threshold (no leakage)
    df2 = df.copy()
    df2.loc[i, "n"] = 999
    f2 = hr.build_features(df2)
    assert f2.loc[i, hr.FEATURES + ["threshold"]].equals(f.loc[i, hr.FEATURES + ["threshold"]])


def test_precision_at_k():
    frame = pd.DataFrame({"day": [1, 1, 1, 2, 2, 2], "y": [1, 0, 0, 0, 1, 1], "s": [0.9, 0.1, 0.2, 0.8, 0.7, 0.1]})
    assert hr.precision_at_k(frame, "s", k=1) == pytest.approx(0.5)
