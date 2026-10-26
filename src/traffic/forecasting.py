"""
Time-series forecasting models for hourly traffic volume.
Trains on historical observations with lag features and calendar harmonics.
"""

from __future__ import annotations

import math
from typing import Literal
import pandas as pd
import numpy as np
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, root_mean_squared_error, r2_score


FEATURE_COLS = ["sin_hour", "cos_hour", "dow", "is_weekend", "lag_1", "lag_2", "lag_24", "lag_168", "rolling_24"]


def build_forecasting_features(df: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """Generate time-series lag and temporal harmonic features for traffic volume."""
    data = df.copy()
    if not isinstance(data.index, pd.DatetimeIndex):
        if "date_time" in data.columns:
            data = data.set_index("date_time")
        else:
            raise ValueError("DataFrame must have 'date_time' column or DatetimeIndex")

    # Regularize hourly frequency and interpolate single-hour gaps
    vol = data["traffic_volume"].asfreq("h").interpolate(method="time", limit=3)

    feat = pd.DataFrame(index=vol.index)
    feat["traffic_volume"] = vol
    feat["hour"] = feat.index.hour
    feat["dow"] = feat.index.dayofweek
    feat["is_weekend"] = feat["dow"].isin([5, 6]).astype(int)

    feat["sin_hour"] = np.sin(2 * np.pi * feat["hour"] / 24)
    feat["cos_hour"] = np.cos(2 * np.pi * feat["hour"] / 24)

    feat["lag_1"] = feat["traffic_volume"].shift(1)
    feat["lag_2"] = feat["traffic_volume"].shift(2)
    feat["lag_24"] = feat["traffic_volume"].shift(24)
    feat["lag_168"] = feat["traffic_volume"].shift(168)
    feat["rolling_24"] = feat["traffic_volume"].shift(1).rolling(24).mean()

    clean = feat.dropna().copy()
    return clean, FEATURE_COLS


def train_and_forecast_traffic(
    df: pd.DataFrame,
    horizon_hours: int = 48,
    alpha: float = 1.0,
) -> tuple[pd.DataFrame, dict]:
    """
    Train time-series Ridge model on historical traffic and generate recursive multi-step forecast.
    Evaluates on the last `horizon_hours` of the dataset against a 24-hour persistence baseline.
    """
    clean, features = build_forecasting_features(df)
    if len(clean) < horizon_hours + 168:
        raise ValueError(f"Not enough clean observations ({len(clean)}) for horizon {horizon_hours}")

    train = clean.iloc[:-horizon_hours]
    test = clean.iloc[-horizon_hours:]

    model = Ridge(alpha=alpha)
    model.fit(train[features], train["traffic_volume"])

    # 24-hour seasonal persistence baseline: y_hat(t) = y(t - 24)
    base_preds = test["lag_24"].values
    base_mae = mean_absolute_error(test["traffic_volume"], base_preds)
    base_rmse = root_mean_squared_error(test["traffic_volume"], base_preds)
    base_r2 = r2_score(test["traffic_volume"], base_preds)

    # Recursive multi-step forecast over the horizon
    history_vol = list(train["traffic_volume"].values)
    preds = []

    for i in range(len(test)):
        idx = test.index[i]
        h = idx.hour
        dow = idx.dayofweek
        is_w = 1 if dow in [5, 6] else 0
        sin_h = math.sin(2 * math.pi * h / 24)
        cos_h = math.cos(2 * math.pi * h / 24)

        l1 = history_vol[-1]
        l2 = history_vol[-2]
        l24 = history_vol[-24]
        l168 = history_vol[-168] if len(history_vol) >= 168 else l24
        roll24 = float(np.mean(history_vol[-24:]))

        row_df = pd.DataFrame([[sin_h, cos_h, dow, is_w, l1, l2, l24, l168, roll24]], columns=features)
        y_hat = float(model.predict(row_df)[0])
        y_hat = max(0.0, y_hat)  # physical lower bound
        preds.append(y_hat)
        history_vol.append(y_hat)

    # Evaluation metrics
    mae = float(mean_absolute_error(test["traffic_volume"], preds))
    rmse = float(root_mean_squared_error(test["traffic_volume"], preds))
    r2 = float(r2_score(test["traffic_volume"], preds))
    improvement_pct = float((base_mae - mae) / base_mae * 100) if base_mae > 0 else 0.0

    residuals = test["traffic_volume"].values - np.array(preds)
    residual_std = float(np.std(residuals))

    res_df = pd.DataFrame({
        "timestamp": test.index,
        "actual": test["traffic_volume"].values,
        "forecast": preds,
        "baseline_24h": base_preds,
        "residual": residuals,
        "lower_bound": np.maximum(0.0, np.array(preds) - 1.96 * residual_std),
        "upper_bound": np.array(preds) + 1.96 * residual_std,
    })

    coefficients = dict(zip(features, [round(float(c), 3) for c in model.coef_]))

    metrics = {
        "model_name": "Ridge Multi-step Forecaster",
        "horizon_hours": horizon_hours,
        "test_start": str(test.index[0]),
        "test_end": str(test.index[-1]),
        "train_samples": len(train),
        "test_samples": len(test),
        "mae": mae,
        "rmse": rmse,
        "r2": r2,
        "baseline_mae": float(base_mae),
        "baseline_rmse": float(base_rmse),
        "baseline_r2": float(base_r2),
        "improvement_pct": improvement_pct,
        "coefficients": coefficients,
        "intercept": float(model.intercept_),
    }

    return res_df, metrics
