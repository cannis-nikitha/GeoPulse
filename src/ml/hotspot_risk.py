"""
Experimental incident-risk model: which neighbourhoods (NTAs) are likely to see UNUSUALLY HIGH
incident activity on a given day. This is a risk estimate, not a prediction of specific accidents.

    python -m src.ml.hotspot_risk train [--activate]
    python -m src.ml.hotspot_risk predict --date 2024-01-01

Unit:    NTA x calendar day (local NYC time)
Target:  y(D) = 1 if incidents(NTA, D) > max(p90 of the NTA's daily counts over [D-365, D-1], 1) -
         "unusually high relative to the area's own previous year". The threshold uses past days only, so it
         is known in advance and adapts to long-term change (a fixed threshold learned in 2019-2021 made
         exceedances drop from 5.7 % to 1.5 % of days in 2023 because citywide reporting fell 54 %).
Features (all known before day D, except weather which stands in for a day-ahead forecast):
         lag-1 count, 7-day and 28-day trailing means, same weekday last week, expanding mean of past
         days, day of week, month, weekend flag, area km², borough weather on D (precipitation,
         temperature, snow), borough mean traffic speed on D-1
Split:   2019 is history only; train 2020-2021 (includes the lockdown), validation 2022 (model selection),
         test 2023 (historical backtest). Chronological - no shuffling.
Models:  baselines (training exceedance rate per NTA; yesterday's count) vs RandomForest and
         HistGradientBoosting. Metrics: ROC-AUC, PR-AUC, Brier score, precision@k per day.
Uncertainty: standard deviation of the RandomForest trees' probabilities for each prediction.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import joblib
import numpy as np
import pandas as pd

from src import config
from src.db.conn import direct_conn

MODEL_NAME = "nta_daily_incident_risk"
TRAIN_END, VALID_END = date(2022, 1, 1), date(2023, 1, 1)
FEATURES = ["lag1", "mean7", "mean28", "same_dow_last_week", "expanding_mean", "dow", "month", "weekend",
            "area_km2", "precip_mm", "temp_c", "snow_cm", "speed_kmh_prev"]
K = 20


def _sql(q: str, params=None) -> pd.DataFrame:
    with direct_conn() as conn:
        rows = conn.execute(q, params).fetchall()
    return pd.DataFrame(rows)


def load_panel(end: date | None = None) -> pd.DataFrame:
    """Complete NTA x day grid with incident counts (zeros are confirmed within incident coverage)."""
    counts = _sql("""SELECT nta_id AS area_id, occurred_at_local::date AS day, count(*) AS n FROM incidents
                     WHERE nta_id IS NOT NULL GROUP BY 1, 2""")
    areas = _sql("SELECT area_id, borough, area_km2 FROM areas WHERE area_type = 'nta'")
    d0, d1 = counts["day"].min(), counts["day"].max()
    days = pd.date_range(d0, max(d1, end or d1), freq="D").date
    active = counts.groupby("area_id")["n"].sum()
    areas = areas[areas["area_id"].isin(active[active >= 50].index)]       # NTAs with too few incidents are excluded
    grid = pd.MultiIndex.from_product([areas["area_id"], days], names=["area_id", "day"]).to_frame(index=False)
    df = grid.merge(counts, on=["area_id", "day"], how="left").merge(areas, on="area_id")
    df["n"] = df["n"].fillna(0).astype(int)
    df.loc[pd.to_datetime(df["day"]) > pd.Timestamp(d1), "n"] = -1        # beyond data: unknown, not zero
    wx = _sql("SELECT borough, day, precip_mm, temp_c, snow_cm, speed_kmh FROM mv_borough_day_panel")
    df = df.merge(wx, on=["borough", "day"], how="left")
    return df.sort_values(["area_id", "day"]).reset_index(drop=True), d1


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    n = df["n"].where(df["n"] >= 0).astype(float)
    g = n.groupby(df["area_id"])
    df["lag1"] = g.shift(1)
    df["mean7"] = g.transform(lambda s: s.shift(1).rolling(7, min_periods=7).mean())
    df["mean28"] = g.transform(lambda s: s.shift(1).rolling(28, min_periods=28).mean())
    df["same_dow_last_week"] = g.shift(7)
    df["expanding_mean"] = g.transform(lambda s: s.shift(1).expanding(min_periods=28).mean())
    dt = pd.to_datetime(df["day"])
    df["dow"], df["month"] = dt.dt.dayofweek, dt.dt.month
    df["weekend"] = (df["dow"] >= 5).astype(int)
    df["speed_kmh_prev"] = df.groupby("area_id")["speed_kmh"].shift(1)
    df["speed_kmh_prev"] = df["speed_kmh_prev"].fillna(35.0)
    # adaptive target threshold from the previous 365 days only (known before day D)
    df["threshold"] = g.transform(lambda s: s.shift(1).rolling(365, min_periods=300).quantile(0.9)).clip(lower=1.0)
    return df


def precision_at_k(frame: pd.DataFrame, score: str, k: int = K) -> float:
    top = frame.sort_values(score, ascending=False).groupby("day").head(k)
    return float(top["y"].mean())


def _safe_float(v):
    import math
    try:
        f = float(v)
        return round(f, 4) if not (math.isnan(f) or math.isinf(f)) else None
    except Exception:
        return None


def evaluate(frame: pd.DataFrame, score: str) -> dict:
    from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score

    y, s = frame["y"].to_numpy(), frame[score].to_numpy()
    out = {}
    try:
        out["roc_auc"] = _safe_float(roc_auc_score(y, s))
    except Exception:
        out["roc_auc"] = None
    try:
        out["pr_auc"] = _safe_float(average_precision_score(y, s))
    except Exception:
        out["pr_auc"] = None
    try:
        out[f"precision_at_{K}_per_day"] = _safe_float(precision_at_k(frame, score))
    except Exception:
        out[f"precision_at_{K}_per_day"] = None
    if s.min() >= 0 and s.max() <= 1:
        try:
            out["brier"] = _safe_float(brier_score_loss(y, s))
        except Exception:
            out["brier"] = None
    return out


def train(activate: bool = False) -> dict:
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import make_pipeline

    raw, last_day = load_panel()
    df = build_features(raw)
    df = df[(df["n"] >= 0) & df["mean28"].notna() & df["threshold"].notna()]
    df["y"] = (df["n"] > df["threshold"]).astype(int)
    day = pd.to_datetime(df["day"])
    tr, va, te = df[day < pd.Timestamp(TRAIN_END)], df[(day >= pd.Timestamp(TRAIN_END)) & (day < pd.Timestamp(VALID_END))], \
        df[day >= pd.Timestamp(VALID_END)]
    rate = tr.groupby("area_id")["y"].mean()

    def baselines(f):
        f = f.copy()
        f["base_hist_rate"] = f["area_id"].map(rate).fillna(rate.mean())
        f["base_yesterday"] = f["lag1"] / f["threshold"]
        return f

    va, te = baselines(va), baselines(te)
    hgb = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.06, max_leaf_nodes=31, l2_regularization=1.0,
                                         random_state=42).fit(tr[FEATURES], tr["y"])
    rf = make_pipeline(SimpleImputer(strategy="median"),
                       RandomForestClassifier(n_estimators=200, max_depth=12, min_samples_leaf=20, n_jobs=-1,
                                              random_state=42)).fit(tr[FEATURES], tr["y"])
    for f in (va, te):
        f["hgb"] = hgb.predict_proba(f[FEATURES])[:, 1]
        f["rf"] = rf.predict_proba(f[FEATURES])[:, 1]
    metrics = {split: {name: evaluate(f, name) for name in ("base_hist_rate", "base_yesterday", "rf", "hgb")}
               for split, f in (("validation_2022", va), ("test_2023", te))}
    chosen = max(("rf", "hgb"), key=lambda m: (metrics["validation_2022"][m].get("pr_auc") or 0.0))   # selected on validation
    imp = None
    try:
        from sklearn.inspection import permutation_importance

        sample = te.sample(min(len(te), 20000), random_state=1)
        model = hgb if chosen == "hgb" else rf
        pi = permutation_importance(model, sample[FEATURES], sample["y"], scoring="average_precision", n_repeats=3,
                                    random_state=1)
        imp = dict(sorted(zip(FEATURES, np.round(pi.importances_mean, 5).tolist()), key=lambda kv: -kv[1]))
    except Exception:
        pass
    version = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = config.MODELS_DIR / MODEL_NAME / version
    out_dir.mkdir(parents=True, exist_ok=True)
    bundle = {"hgb": hgb, "rf": rf, "chosen": chosen, "features": FEATURES,
              "hist_rate": rate.to_dict(), "last_data_day": str(last_day)}
    joblib.dump(bundle, out_dir / "model.joblib")
    meta = {"version": version, "model_name": MODEL_NAME, "chosen_model": chosen, "features": FEATURES,
            "target": "incidents(NTA, D) > max(p90 of the NTA's daily counts over the previous 365 days, 1)",
            "periods": {"history_only": "2019", "train": f"2020-01-01..{TRAIN_END - timedelta(days=1)}",
                        "validation": "2022", "test": "2023",
                        "last_data_day": str(last_day)},
            "rows": {"train": len(tr), "validation": len(va), "test": len(te)},
            "positive_rate": {"train": round(float(tr["y"].mean()), 4), "test": round(float(te["y"].mean()), 4)},
            "metrics": metrics, "permutation_importance_test_pr_auc": imp,
            "limitations": [
                "Experimental risk estimate from historical patterns; it does not predict specific accidents.",
                "Weather on the target day is the observed reanalysis value, standing in for a forecast.",
                "Training data include the 2020 lockdown; collision reporting fell 54 % between 2019 and 2023.",
                "Thresholds are each NTA's trailing 365-day 90th percentile of daily counts (minimum 1).",
                "Neighbourhoods with fewer than 50 incidents in 2019-2023 are excluded."]}
    (out_dir / "metadata.json").write_text(json.dumps(meta, indent=1, default=str), encoding="utf-8")
    from psycopg.types.json import Jsonb

    with direct_conn(autocommit=True) as conn, conn.transaction():
        if activate:
            conn.execute("UPDATE ml_models SET is_active = false WHERE model_name = %s", (MODEL_NAME,))
        conn.execute("""INSERT INTO ml_models (version, model_name, is_active, artifact, config, features, metrics,
                                               periods, notes) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                     (version, MODEL_NAME, activate, config.rel(out_dir / "model.joblib"),
                      Jsonb({"chosen_model": chosen, "train_end": str(TRAIN_END), "valid_end": str(VALID_END), "k": K}),
                      Jsonb(FEATURES), Jsonb(metrics), Jsonb(meta["periods"]), "; ".join(meta["limitations"])))
    return meta


def active_model() -> tuple[dict, dict]:
    with direct_conn() as conn:
        row = conn.execute("""SELECT * FROM ml_models WHERE model_name = %s
                              ORDER BY is_active DESC, created_at DESC LIMIT 1""", (MODEL_NAME,)).fetchone()
    if not row:
        raise FileNotFoundError("no trained model - run: python -m src.ml.hotspot_risk train --activate")
    return row, joblib.load(config.PROJECT_ROOT / row["artifact"])


def predict(day: date, top: int = 20) -> dict:
    row, bundle = active_model()
    last = date.fromisoformat(bundle["last_data_day"])
    if day > last + timedelta(days=1):
        raise ValueError(f"supported dates: up to {last + timedelta(days=1)} (the day after the latest data); "
                         "later dates have no lag features")
    raw, _ = load_panel(end=max(day, last))
    df = build_features(raw)
    f = df[df["day"] == day].copy()
    if f.empty or f["mean28"].isna().all():
        raise ValueError("insufficient history before this date (needs 28 days)")
    f = f[f["threshold"].notna()]
    model = bundle[bundle["chosen"]]
    f["risk"] = model.predict_proba(f[FEATURES])[:, 1]
    rf = bundle["rf"]
    X = rf[:-1].transform(f[FEATURES])
    trees = np.stack([t.predict_proba(X)[:, 1] for t in rf[-1].estimators_])
    f["uncertainty_sd"] = trees.std(axis=0)
    f["base_rate"] = f["area_id"].map(bundle["hist_rate"])
    names = _sql("SELECT area_id, name FROM areas WHERE area_type = 'nta'")
    f = f.merge(names, on="area_id")
    mode = "backtest" if day <= last else "forecast"
    f = f.sort_values("risk", ascending=False)
    items = [{"area_id": r.area_id, "name": r.name, "borough": r.borough, "risk_score": round(float(r.risk), 4),
              "uncertainty_sd": round(float(r.uncertainty_sd), 4), "historical_rate": round(float(r.base_rate), 4),
              "threshold_incidents": float(r.threshold), "recent_mean_7d": round(float(r.mean7), 2),
              "actual_incidents": int(r.n) if mode == "backtest" else None,
              "actual_exceeded": bool(r.n > r.threshold) if mode == "backtest" else None}
             for r in f.head(top).itertuples()]
    return {"date": str(day), "mode": mode, "model_version": row["version"], "model": bundle["chosen"],
            "label": "EXPERIMENTAL RISK ESTIMATE - historical pattern model, not a prediction of specific accidents",
            "areas_scored": len(f), "items": items,
            "explanation": "risk_score = model probability that the NTA's incidents exceed its usual 90th-percentile "
                           "day; uncertainty_sd = spread of RandomForest tree probabilities; historical_rate = share "
                           "of training days the NTA exceeded its threshold"}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("train")
    t.add_argument("--activate", action="store_true")
    p = sub.add_parser("predict")
    p.add_argument("--date", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "train":
        meta = train(a.activate)
        print(json.dumps({k: meta[k] for k in ("version", "chosen_model", "rows", "positive_rate", "metrics")}, indent=1))
    else:
        print(json.dumps(predict(date.fromisoformat(a.date), 10), indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
