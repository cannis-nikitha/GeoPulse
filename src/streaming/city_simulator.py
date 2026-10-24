"""
Smart-city event producer: historical REPLAY of real records, or a configurable SIMULATOR.

    # real NYC records for a period, in event-time order (data_mode=HISTORICAL_REPLAY, data_origin=REAL)
    python -m src.streaming.city_simulator replay --start 2023-07-01 --end 2023-07-03 --rate 50

    # simulated events (data_origin=SIMULATED) with late, duplicate and dropped-sensor injection
    python -m src.streaming.city_simulator simulate --hours 24 --rate 50 --late-share 0.05 \
        --duplicate-share 0.03 --drop-sensor SIM-003

Events go to three Kafka topics (config.CITY_TOPICS). Neither mode is a live feed, and every event
says so in data_mode. Graceful stop: create outputs/runtime/city_producer.stop.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.ops.jobs import stop_flag
from src.streaming.city_events import validate

STATUS = config.STREAMING_DIR / "city_producer_status.json"
TZ = config.CITY_TIMEZONE


def _iso(ts) -> str:
    return ts.isoformat()


def replay_events(start: str, end: str) -> list[dict]:
    """Real records from PostGIS for [start, end], merged across types and sorted by event time."""
    from src.db.conn import fetch_all

    p = {"s": start, "e": end}
    inc = fetch_all("""SELECT incident_id, occurred_at, severity, persons_injured, persons_killed, involves, nta_id,
                              ST_Y(geom) AS lat, ST_X(geom) AS lon
                       FROM incidents WHERE occurred_at_local >= %(s)s::date AND occurred_at_local < %(e)s::date + 1""", p)
    aq = fetch_all("""SELECT h.station_id, h.parameter, h.observed_at, h.value, h.unit, s.nta_id,
                             ST_Y(s.geom) AS lat, ST_X(s.geom) AS lon
                      FROM aq_hourly h JOIN aq_stations s USING (station_id)
                      WHERE h.observed_at_local >= %(s)s::date AND h.observed_at_local < %(e)s::date + 1""", p)
    wx = fetch_all("""SELECT w.place, w.observed_at, w.temperature_c, w.precipitation_mm, ST_Y(p.geom) AS lat,
                             ST_X(p.geom) AS lon
                      FROM weather_hourly w JOIN weather_points p USING (place)
                      WHERE w.observed_at_local >= %(s)s::date AND w.observed_at_local < %(e)s::date + 1""", p)
    base = {"schema_version": 1, "data_origin": "REAL", "data_mode": "HISTORICAL_REPLAY"}
    ev = [{**base, "event_type": "incident", "event_id": f"incident:{r['incident_id']}", "entity_id": r["incident_id"],
           "event_time": _iso(r["occurred_at"]), "lat": r["lat"], "lon": r["lon"], "area_id": r["nta_id"],
           "severity": r["severity"], "persons_injured": r["persons_injured"], "persons_killed": r["persons_killed"],
           "involves": r["involves"]} for r in inc]
    ev += [{**base, "event_type": "pollution", "event_id": f"pollution:{r['station_id']}:{r['parameter']}:"
            f"{r['observed_at']:%Y%m%d%H}", "entity_id": r["station_id"], "event_time": _iso(r["observed_at"]),
            "lat": r["lat"], "lon": r["lon"], "area_id": r["nta_id"], "parameter": r["parameter"],
            "value": r["value"], "unit": r["unit"]} for r in aq]
    ev += [{**base, "event_type": "weather", "event_id": f"weather:{r['place']}:{r['observed_at']:%Y%m%d%H}",
            "entity_id": r["place"], "event_time": _iso(r["observed_at"]), "lat": r["lat"], "lon": r["lon"],
            "temperature_c": r["temperature_c"], "precipitation_mm": r["precipitation_mm"]} for r in wx]
    ev.sort(key=lambda e: e["event_time"])
    return ev


def simulated_events(hours: int, seed: int, late_share: float, dup_share: float, drop_sensor: str | None,
                     start: datetime | None = None) -> list[dict]:
    from src.ingestion import generator as g

    rng = random.Random(seed)
    start = start or datetime(2024, 1, 15, tzinfo=timezone.utc)
    base = {"schema_version": 1, "data_origin": "SIMULATED", "data_mode": "SIMULATED"}
    incidents = g.generate_incidents(max(50, hours * 12), start.replace(tzinfo=None), max(1, hours // 24 or 1),
                                     seed, defects=False)
    stations = g.generate_stations(8, seed)
    ev = []
    for r in incidents:
        t = datetime.fromisoformat(r["crash_date"][:10] + "T" + r["crash_time"]).replace(tzinfo=timezone.utc)
        injured, killed = int(r["number_of_persons_injured"]), int(r["number_of_persons_killed"])
        ev.append({**base, "event_type": "incident", "event_id": f"incident:SIM-{r['collision_id']}",
                   "entity_id": f"SIM-{r['collision_id']}", "event_time": _iso(t), "lat": float(r["latitude"]),
                   "lon": float(r["longitude"]), "severity": "fatal" if killed else ("injury" if injured else
                                                                                    "property_damage"),
                   "persons_injured": injured, "persons_killed": killed})
    for p in g.generate_pollution(stations, start.replace(tzinfo=None), hours, seed):
        if drop_sensor and p["station_id"] == drop_sensor and p["observed_at"] > (start + timedelta(hours=hours / 3)
                                                                                  ).replace(tzinfo=None).isoformat():
            continue                                      # sensor goes silent -> stale-sensor alert
        t = datetime.fromisoformat(p["observed_at"]).replace(tzinfo=timezone.utc)
        for param, v in (("pm25", p["pm25"] * (4.5 if rng.random() < 0.02 else 1.0)), ("no2", p["no2_ppb"])):
            ev.append({**base, "event_type": "pollution", "event_id": f"pollution:{p['station_id']}:{param}:{t:%Y%m%d%H}",
                       "entity_id": p["station_id"], "event_time": _iso(t), "lat": p["lat"], "lon": p["lon"],
                       "parameter": param, "value": round(v, 1), "unit": "ug/m3" if param == "pm25" else "ppb"})
    ev.sort(key=lambda e: e["event_time"])
    for i in rng.sample(range(len(ev)), int(len(ev) * dup_share)):     # duplicates (same event_id)
        ev.insert(i + rng.randint(1, 20), dict(ev[i]))
    for i in rng.sample(range(len(ev)), int(len(ev) * late_share)):    # late arrivals: shift later in the stream
        e = ev.pop(i)
        ev.insert(min(len(ev), i + rng.randint(50, 400)), e)
    return ev


def publish(events: list[dict], rate: float, mode: str) -> dict:
    from kafka import KafkaProducer

    from src.streaming.kafka_admin import ensure_topic

    for topic in config.CITY_TOPICS.values():
        ensure_topic(topic)
    prod = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS, acks="all", linger_ms=10,
                         value_serializer=lambda v: json.dumps(v).encode())
    stop = stop_flag("city_producer")
    stop.unlink(missing_ok=True)
    stats = {"mode": mode, "planned": len(events), "sent": 0, "invalid_skipped": 0, "acked": 0, "failed": 0,
             "started_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}

    def ok(_):
        stats["acked"] += 1

    def err(_):
        stats["failed"] += 1

    t0, last = time.time(), 0.0
    state = "COMPLETED"
    for i, e in enumerate(events):
        if stop.exists():
            state = "STOPPED"
            break
        good, _ = validate(e)
        if not good:
            stats["invalid_skipped"] += 1
            continue
        e = {**e, "published_at_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds")}
        prod.send(config.CITY_TOPICS[e["event_type"]], key=e["entity_id"].encode(), value=e) \
            .add_callback(ok).add_errback(err)
        stats["sent"] += 1
        stats["last_event_time"] = e["event_time"]
        if time.time() - last > 1:
            STATUS.write_text(json.dumps({**stats, "state": "RUNNING",
                                          "heartbeat_utc": datetime.now(timezone.utc).isoformat()}), encoding="utf-8")
            last = time.time()
        if rate > 0:
            time.sleep(1.0 / rate)
    prod.flush(30)
    prod.close()
    stats.update(state=state, heartbeat_utc=datetime.now(timezone.utc).isoformat(),
                 seconds=round(time.time() - t0, 1))
    STATUS.write_text(json.dumps(stats), encoding="utf-8")
    return stats


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    r = sub.add_parser("replay")
    r.add_argument("--start", required=True)
    r.add_argument("--end", required=True)
    r.add_argument("--rate", type=float, default=50, help="events per second (0 = unthrottled)")
    s = sub.add_parser("simulate")
    s.add_argument("--hours", type=int, default=24)
    s.add_argument("--rate", type=float, default=50)
    s.add_argument("--seed", type=int, default=42)
    s.add_argument("--late-share", type=float, default=0.05)
    s.add_argument("--duplicate-share", type=float, default=0.03)
    s.add_argument("--drop-sensor", default="SIM-003")
    a = ap.parse_args(argv)
    config.ensure_dirs()
    events = (replay_events(a.start, a.end) if a.mode == "replay" else
              simulated_events(a.hours, a.seed, a.late_share, a.duplicate_share, a.drop_sensor))
    print(f"{a.mode}: {len(events):,} events prepared")
    print(json.dumps(publish(events, a.rate, a.mode)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
