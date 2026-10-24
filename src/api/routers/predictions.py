"""Experimental incident-risk estimates and the model registry."""

from __future__ import annotations

import json
import threading
import time
from datetime import date

from fastapi import APIRouter, HTTPException, Query

from src import config
from src.api.common import envelope, handle_errors
from src.db.conn import fetch_all

router = APIRouter(prefix="/predictions", tags=["predictions"])
_training: dict[str, threading.Thread] = {}


@router.get("/risk", summary="EXPERIMENTAL neighbourhood incident-risk estimates for a date")
def risk(day: date = Query(..., alias="date", examples=["2024-01-01"]), top: int = Query(20, ge=1, le=262)):
    from src.ml.hotspot_risk import predict

    t0 = time.perf_counter()
    try:
        with handle_errors():
            res = predict(day, top)
    except FileNotFoundError as exc:
        raise HTTPException(503, detail={"code": "model_unavailable", "message": str(exc)})
    except ValueError as exc:
        raise HTTPException(422, detail={"code": "unsupported_date", "message": str(exc)})
    return envelope(res, origin="REAL", t0=t0, notes=[res["label"],
                    "mode=backtest compares with what actually happened; mode=forecast has no ground truth yet"])


@router.get("/models", summary="Model registry: versions, metrics, periods")
def models():
    with handle_errors():
        rows = fetch_all("""SELECT version, model_name, created_at, is_active, artifact, config, features, metrics,
                                   periods, notes FROM ml_models ORDER BY created_at DESC""")
    return envelope(rows, origin=None)


@router.get("/models/{version}", summary="Full metadata for one model version")
def model_detail(version: str):
    path = config.MODELS_DIR / "nta_daily_incident_risk" / version / "metadata.json"
    if not path.exists():
        raise HTTPException(404, detail={"code": "not_found", "message": f"model {version} not found"})
    return envelope(json.loads(path.read_text(encoding="utf-8")), origin=None)


@router.post("/retrain", status_code=202, summary="Retrain on the current data (new version; optional activation)")
def retrain(activate: bool = False):
    from src.ml.hotspot_risk import train

    if "train" in _training and _training["train"].is_alive():
        raise HTTPException(409, detail={"code": "already_running", "message": "training is already running"})
    th = threading.Thread(target=train, args=(activate,), daemon=True)
    th.start()
    _training["train"] = th
    return envelope({"accepted": True, "activate": activate}, origin=None, notes=["poll GET /api/v1/predictions/models"])
