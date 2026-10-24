"""Streaming events, alert history, streaming-job status and producer/consumer control."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Literal

import yaml
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from src import config
from src.api.common import envelope, handle_errors
from src.db.conn import fetch_all, fetch_one
from src.ops import health as ops_health
from src.ops import jobs

router = APIRouter(tags=["streaming"])


def _read(path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


@router.get("/stream/status", summary="Streaming job status: Kafka, producer and Structured Streaming consumer")
def stream_status():
    consumer = _read(config.STREAMING_DIR / "city_consumer_status.json") or {}
    producer = _read(config.STREAMING_DIR / "city_producer_status.json") or {}
    age = ops_health.age_seconds(consumer.get("heartbeat_utc"))
    return envelope({
        "kafka": ops_health.check_kafka(timeout_ms=3000),
        "consumer": {"running": jobs.is_running("city_consumer") and age is not None and age < 45,
                     "heartbeat_age_s": age, **{k: consumer.get(k) for k in (
                         "state", "valid", "invalid", "stored_new", "duplicates_ignored", "alerts_new",
                         "alerts_by_rule", "max_event_time", "batches", "queries", "error")}},
        "producer": {"running": jobs.is_running("city_producer"), **producer},
    }, origin="MIXED", notes=["streamed data is either HISTORICAL_REPLAY of real records or SIMULATED - never a "
                              "live feed; see data_mode on each event"])


@router.get("/stream/events", summary="Recent processed stream events")
def recent_events(event_type: Literal["incident", "pollution", "weather"] | None = None,
                  data_mode: Literal["HISTORICAL_REPLAY", "SIMULATED"] | None = None,
                  limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    with handle_errors():
        rows = fetch_all("""SELECT event_id, event_type, data_origin, data_mode, event_time, entity_id, area_id,
                                   ST_Y(geom) AS lat, ST_X(geom) AS lon, payload, ingested_at
                            FROM stream_events
                            WHERE (%(t)s::text IS NULL OR event_type = %(t)s) AND (%(m)s::text IS NULL OR data_mode = %(m)s)
                            ORDER BY ingested_at DESC, event_time DESC LIMIT %(l)s OFFSET %(o)s""",
                         {"t": event_type, "m": data_mode, "l": limit, "o": offset})
        total = fetch_one("SELECT count(*) AS n FROM stream_events")["n"]
    return envelope(rows, origin="MIXED", total=total, limit=limit, offset=offset)


@router.get("/alerts", summary="Alert history (deduplicated)")
def alerts(rule: Literal["pollution_threshold", "severe_incident", "incident_surge", "stale_sensor"] | None = None,
           area_id: str | None = None, since: datetime | None = None,
           data_mode: Literal["HISTORICAL_REPLAY", "SIMULATED"] | None = None,
           limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    p = {"r": rule, "a": area_id, "s": since, "m": data_mode, "l": limit, "o": offset}
    where = """(%(r)s::text IS NULL OR rule = %(r)s) AND (%(a)s::text IS NULL OR area_id = %(a)s)
               AND (%(s)s::timestamptz IS NULL OR coalesce(event_time, window_start) >= %(s)s)
               AND (%(m)s::text IS NULL OR data_mode = %(m)s)"""
    with handle_errors():
        rows = fetch_all(f"""SELECT alert_id, rule, severity, entity_id, area_id, window_start, window_end, event_time,
                                    value, threshold, message, data_origin, data_mode, ST_Y(geom) AS lat,
                                    ST_X(geom) AS lon, created_at
                             FROM alerts WHERE {where} ORDER BY alert_id DESC LIMIT %(l)s OFFSET %(o)s""", p)
        total = fetch_one(f"SELECT count(*) AS n FROM alerts WHERE {where}", p)["n"]
        by_rule = fetch_all("SELECT rule, count(*) AS n FROM alerts GROUP BY rule ORDER BY 2 DESC")
    return envelope(rows, origin="MIXED", total=total, limit=limit, offset=offset, by_rule=by_rule)


@router.get("/alerts/rules", summary="Configured alert rules, thresholds and windows")
def alert_rules():
    return envelope(yaml.safe_load(config.ALERT_RULES_FILE.read_text(encoding="utf-8")), origin=None)


@router.get("/stream/sensors", summary="Sensor freshness (stale-sensor state)")
def sensors():
    with handle_errors():
        rows = fetch_all("SELECT * FROM sensor_status ORDER BY stale DESC, last_event_time")
    return envelope(rows, origin="MIXED")


class ProducerRequest(BaseModel):
    mode: Literal["replay", "simulate"] = "replay"
    start: str = Field("2023-07-01", pattern=r"^\d{4}-\d{2}-\d{2}$")
    end: str = Field("2023-07-02", pattern=r"^\d{4}-\d{2}-\d{2}$")
    hours: int = Field(24, ge=1, le=24 * 14)
    rate: float = Field(50, ge=0, le=5000)


@router.post("/stream/producer/start", status_code=202, summary="Start the replay producer or the simulator")
def start_producer(req: ProducerRequest):
    args = (["replay", "--start", req.start, "--end", req.end] if req.mode == "replay"
            else ["simulate", "--hours", str(req.hours)]) + ["--rate", str(req.rate)]
    try:
        info = jobs.start_process("city_producer", jobs.python_cmd("src.streaming.city_simulator", *args))
    except RuntimeError as exc:
        raise HTTPException(409, detail={"code": "already_running", "message": str(exc)})
    return envelope(info, origin=None)


@router.post("/stream/producer/stop", summary="Stop the producer gracefully")
def stop_producer():
    return envelope({"result": jobs.stop_process("city_producer", grace_seconds=10)}, origin=None)


@router.post("/stream/consumer/start", status_code=202, summary="Start the Structured Streaming consumer")
def start_consumer(reset: bool = False):
    if jobs.container_state("geopulse-spark") != "running":
        raise HTTPException(503, detail={"code": "spark_unavailable",
                                         "message": "docker compose --profile spark --profile stream up -d"})
    args = ["--reset"] if reset else []
    try:
        info = jobs.start_process("city_consumer", jobs.spark_submit_cmd("src/streaming/city_consumer.py", *args,
                                                                          driver_memory="2g"))
    except RuntimeError as exc:
        raise HTTPException(409, detail={"code": "already_running", "message": str(exc)})
    return envelope(info, origin=None, notes=["queries start in ~20 s; poll GET /api/v1/stream/status"])


@router.post("/stream/consumer/stop", summary="Stop the consumer gracefully")
def stop_consumer():
    return envelope({"result": jobs.stop_process("city_consumer", grace_seconds=40,
                                                 container_pattern="city_consumer.py")}, origin=None)
