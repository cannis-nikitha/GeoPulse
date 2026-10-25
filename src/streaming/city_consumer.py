"""
GeoPulse smart-city Structured Streaming consumer (runs in the spark container).

    spark-submit src/streaming/city_consumer.py [--reset] [--starting-offsets earliest]

Topics city-incidents / city-pollution / city-weather  ->  from_json (explicit schema)  ->  validation
  query "events" (foreachBatch, every trigger):
      valid   -> PostGIS stream_events (ON CONFLICT event_id DO NOTHING: duplicates stored once)
      invalid -> PostGIS stream_rejects with reason
      rules   -> pollution_threshold, severe_incident (per event) and stale_sensor (driver-side state
                 persisted in sensor_status so it survives restarts)
  query "surge" (event-time windows, watermark, dropDuplicatesWithinWatermark(event_id)):
      incidents per area per window -> incident_surge alerts against incident_baselines
Alerts are inserted with a unique alert_key, so re-processing never creates duplicate alerts.
Both queries are checkpointed under outputs/streaming/city_checkpoints/. Rules: config/alert_rules.yaml.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import yaml

from src import config

CKPT = config.STREAMING_DIR / "city_checkpoints"
STATUS = config.STREAMING_DIR / "city_consumer_status.json"
STOP = config.RUNTIME_DIR / "city_consumer.stop"
RULES = yaml.safe_load(config.ALERT_RULES_FILE.read_text(encoding="utf-8"))
state = {"valid": 0, "invalid": 0, "stored_new": 0, "duplicates_ignored": 0, "alerts_new": 0,
         "alerts_by_rule": {}, "max_event_time": None, "max_event_time_by_mode": {}, "batches": 0, "errors": []}
last_seen: dict[str, dict] = {}


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def pg():
    import psycopg

    return psycopg.connect(config.postgres_dsn(host=os.environ.get("POSTGRES_HOST", config.POSTGRES_HOST)),
                           autocommit=True)


def schema():
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    s = [("schema_version", IntegerType()), ("event_type", StringType()), ("event_id", StringType()),
         ("data_origin", StringType()), ("data_mode", StringType()), ("event_time", StringType()),
         ("entity_id", StringType()), ("lat", DoubleType()), ("lon", DoubleType()), ("area_id", StringType()),
         ("severity", StringType()), ("persons_injured", IntegerType()), ("persons_killed", IntegerType()),
         ("involves", StringType()), ("parameter", StringType()), ("value", DoubleType()), ("unit", StringType()),
         ("temperature_c", DoubleType()), ("precipitation_mm", DoubleType()), ("published_at_utc", StringType())]
    return StructType([StructField(n, t) for n, t in s])


def parse(raw):
    """Parse + validate in Spark (mirrors src/streaming/city_events.validate)."""
    from pyspark.sql import functions as F

    df = raw.select(F.col("value").cast("string").alias("payload"), "topic", "partition", "offset")
    df = df.withColumn("e", F.from_json("payload", schema())).select("payload", "topic", "partition", "offset", "e.*")
    df = df.withColumn("ts", F.to_timestamp("event_time"))
    bad = lambda c: F.coalesce(c, F.lit(True))  # noqa: E731  NULL comparisons count as failures
    t = F.col("event_type")
    reason = (F.when(F.col("schema_version").isNull() & F.col("event_id").isNull(), "unparseable JSON")
              .when(bad(F.col("schema_version") != 1), "unsupported schema_version")
              .when(F.col("event_id").isNull() | F.col("entity_id").isNull(), "missing id")
              .when(bad(~t.isin("incident", "pollution", "weather")), "unknown event_type")
              .when(bad(~F.col("data_mode").isin("HISTORICAL_REPLAY", "SIMULATED")), "invalid data_mode")
              .when(bad(~F.col("data_origin").isin("REAL", "SIMULATED")), "invalid data_origin")
              .when((F.col("data_origin") == "SIMULATED") & (F.col("data_mode") != "SIMULATED"),
                    "simulated data must use data_mode SIMULATED")
              .when(F.col("ts").isNull() | ~F.col("event_time").rlike(r"([+-]\d\d:\d\d|Z)$"), "invalid event_time")
              .when(F.col("lat").isNotNull() & ~(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180)),
                    "invalid coordinates")
              .when((t == "incident") & bad(~F.col("severity").isin("property_damage", "injury", "fatal")),
                    "invalid severity")
              .when((t == "incident") & ((F.coalesce("persons_injured", F.lit(0)) < 0) |
                                         (F.coalesce("persons_killed", F.lit(0)) < 0)), "negative casualty count")
              .when((t == "pollution") & bad(~F.col("parameter").isin("pm25", "no2")), "invalid pollution parameter")
              .when((t == "pollution") & (F.col("value").isNull() | (F.col("value") < -10) | (F.col("value") > 1000)),
                    "pollution value missing or implausible")
              .when((t == "weather") & F.col("temperature_c").isNull() & F.col("precipitation_mm").isNull(),
                    "weather event without measurements"))
    return df.withColumn("reject_reason", reason)


# ------------------------------------------------------------------ alerts

def insert_alerts(conn, alerts: list[dict]) -> int:
    n = 0
    for a in alerts:
        cur = conn.execute("""
            INSERT INTO alerts (alert_key, rule, severity, entity_id, area_id, window_start, window_end, event_time,
                                value, threshold, message, data_origin, data_mode, geom)
            VALUES (%(alert_key)s, %(rule)s, %(severity)s, %(entity_id)s, %(area_id)s, %(window_start)s,
                    %(window_end)s, %(event_time)s, %(value)s, %(threshold)s, %(message)s, %(data_origin)s,
                    %(data_mode)s, CASE WHEN %(lon)s::float8 IS NULL THEN NULL
                                        ELSE ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326) END)
            ON CONFLICT (alert_key) DO NOTHING""",
                           {"window_start": None, "window_end": None, "event_time": None, "area_id": None,
                            "lat": None, "lon": None, "value": None, "threshold": None, **a})
        if cur.rowcount:
            n += 1
            state["alerts_by_rule"][a["rule"]] = state["alerts_by_rule"].get(a["rule"], 0) + 1
    state["alerts_new"] += n
    return n


def event_rules(rows: list[dict]) -> list[dict]:
    out = []
    pr, sr = RULES["rules"]["pollution_threshold"], RULES["rules"]["severe_incident"]
    for r in rows:
        if r["event_type"] == "pollution" and pr["enabled"]:
            thr = pr["thresholds"].get(r.get("parameter"))
            val = r.get("value")
            if thr is not None and val is not None and val > thr:
                out.append({"alert_key": f"pollution_threshold|{r['event_id']}", "rule": "pollution_threshold",
                            "severity": pr["severity"], "entity_id": r["entity_id"], "area_id": r.get("area_id"),
                            "event_time": r["ts"], "value": val, "threshold": thr, "lat": r.get("lat"),
                            "lon": r.get("lon"), "data_origin": r["data_origin"], "data_mode": r["data_mode"],
                            "message": f"{r.get('parameter')} {val} {r.get('unit', '')} > {thr} at station {r['entity_id']}"})
        if r["event_type"] == "incident" and sr["enabled"]:
            w = sr["when"]
            sev = r.get("severity")
            injured = r.get("persons_injured") or 0
            if sev in w["severity_in"] or injured >= w["or_persons_injured_at_least"]:
                out.append({"alert_key": f"severe_incident|{r['event_id']}", "rule": "severe_incident",
                            "severity": sr["severity"], "entity_id": r["entity_id"], "area_id": r.get("area_id"),
                            "event_time": r["ts"], "value": injured, "lat": r.get("lat"), "lon": r.get("lon"),
                            "data_origin": r["data_origin"], "data_mode": r["data_mode"],
                            "message": f"{sev} incident {r['entity_id']}: {injured} injured, "
                                       f"{r.get('persons_killed', 0)} killed"})
    return out


def stale_rules(conn, rows: list[dict]) -> list[dict]:
    rule = RULES["rules"]["stale_sensor"]
    for r in rows:
        if r["event_type"] in ("pollution", "weather"):
            prev = last_seen.get(r["entity_id"])
            if prev is None or r["ts"] > prev["t"]:
                last_seen[r["entity_id"]] = {"t": r["ts"], "type": r["event_type"], "stale": False,
                                             "mode": r["data_mode"], "origin": r["data_origin"]}
    if not rule["enabled"] or not state["max_event_time_by_mode"]:
        return []
    horizon = timedelta(minutes=rule["stale_after_minutes"])
    out = []
    for sid, s in last_seen.items():
        # compare only within the same data mode: simulated event time must never make a
        # replayed (real) sensor look stale, and vice versa
        clock = state["max_event_time_by_mode"].get(s["mode"])
        if clock is not None and not s["stale"] and clock - s["t"] > horizon:
            s["stale"] = True
            out.append({"alert_key": f"stale_sensor|{sid}|{s['t'].isoformat()}", "rule": "stale_sensor",
                        "severity": rule["severity"], "entity_id": sid, "event_time": s["t"],
                        "value": round((clock - s["t"]).total_seconds() / 60, 1),
                        "threshold": rule["stale_after_minutes"], "data_origin": s["origin"], "data_mode": s["mode"],
                        "message": f"{s['type']} sensor {sid} silent since {s['t'].isoformat()} "
                                   f"(> {rule['stale_after_minutes']} min of event time)"})
    with conn.transaction():
        for sid, s in last_seen.items():
            conn.execute("""INSERT INTO sensor_status (sensor_id, sensor_type, last_event_time, stale, data_mode, updated_at)
                            VALUES (%s, %s, %s, %s, %s, now())
                            ON CONFLICT (sensor_id) DO UPDATE SET last_event_time = EXCLUDED.last_event_time,
                              stale = EXCLUDED.stale, updated_at = now()""",
                         (sid, s["type"], s["t"], s["stale"], s["mode"]))
    return out


def restore_sensor_state(conn) -> None:
    for r in conn.execute("SELECT sensor_id, sensor_type, last_event_time, stale, data_mode FROM sensor_status"):
        if isinstance(r, dict):
            sid, stype, ts, stale, mode = r["sensor_id"], r["sensor_type"], r["last_event_time"], r["stale"], r["data_mode"]
        else:
            sid, stype, ts, stale, mode = r[0], r[1], r[2], r[3], r[4]
        last_seen[sid] = {"t": ts, "type": stype, "stale": stale, "mode": mode,
                          "origin": "SIMULATED" if mode == "SIMULATED" else "REAL"}


# ------------------------------------------------------------------ batch writers

def write_events(batch_df, batch_id: int):
    from pyspark.sql import functions as F

    rows = [r.asDict() for r in batch_df.collect()]
    if not rows:
        return
    valid = [r for r in rows if r["reject_reason"] is None]
    invalid = [r for r in rows if r["reject_reason"] is not None]
    state["valid"] += len(valid)
    state["invalid"] += len(invalid)
    state["batches"] += 1
    for r in valid:
        r["ts"] = r["ts"].replace(tzinfo=timezone.utc) if r["ts"].tzinfo is None else r["ts"]
        if state["max_event_time"] is None or r["ts"] > state["max_event_time"]:
            state["max_event_time"] = r["ts"]
        m = state["max_event_time_by_mode"]
        if r["data_mode"] not in m or r["ts"] > m[r["data_mode"]]:
            m[r["data_mode"]] = r["ts"]
    with pg() as conn:
        with conn.transaction():
            for r in invalid:
                conn.execute("INSERT INTO stream_rejects (reason, payload, kafka_topic, kafka_offset) VALUES (%s,%s,%s,%s)",
                             (r["reject_reason"], r["payload"][:4000], r["topic"], r["offset"]))
            new = 0
            for r in valid:
                payload = {k: r[k] for k in ("severity", "persons_injured", "persons_killed", "involves", "parameter",
                                             "value", "unit", "temperature_c", "precipitation_mm") if r.get(k) is not None}
                cur = conn.execute("""
                    INSERT INTO stream_events (event_id, event_type, data_origin, data_mode, event_time, entity_id,
                        area_id, geom, payload, kafka_topic, kafka_partition, kafka_offset)
                    VALUES (%s,%s,%s,%s,%s,%s,%s, CASE WHEN %s::float8 IS NULL THEN NULL
                            ELSE ST_SetSRID(ST_MakePoint(%s, %s), 4326) END, %s::jsonb, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING""",
                                   (r["event_id"], r["event_type"], r["data_origin"], r["data_mode"], r["ts"],
                                    r["entity_id"], r["area_id"], r["lon"], r["lon"], r["lat"], json.dumps(payload),
                                    r["topic"], r["partition"], r["offset"]))
                new += cur.rowcount
            state["stored_new"] += new
            state["duplicates_ignored"] += len(valid) - new
        insert_alerts(conn, event_rules(valid))
        insert_alerts(conn, stale_rules(conn, valid))


def make_surge_writer(baselines: dict):
    rule = RULES["rules"]["incident_surge"]
    w_hours = RULES["stream"]["window_minutes"] / 60.0

    def threshold(area: str | None) -> float:
        b = baselines.get(area)
        if not b:
            return float(rule["min_count"])
        mean_w, sd_w = b["mean"] * w_hours, b["sd"] * math.sqrt(w_hours)
        return max(float(rule["min_count"]), math.ceil(mean_w + rule["z"] * sd_w))

    def write(batch_df, batch_id: int):
        rows = [r.asDict() for r in batch_df.collect()]
        alerts = []
        for r in rows:
            thr = threshold(r["area_id"])
            if rule["enabled"] and r["incidents"] >= thr:
                ws = r["window_start"].replace(tzinfo=timezone.utc)
                alerts.append({"alert_key": f"incident_surge|{r['area_id']}|{ws.isoformat()}",
                               "rule": "incident_surge", "severity": rule["severity"], "entity_id": r["area_id"],
                               "area_id": r["area_id"], "window_start": ws,
                               "window_end": r["window_end"].replace(tzinfo=timezone.utc), "value": r["incidents"],
                               "threshold": thr, "data_origin": r["data_origin"], "data_mode": r["data_mode"],
                               "message": f"{r['incidents']} incidents in {r['area_id']} within "
                                          f"{RULES['stream']['window_minutes']} min (threshold {thr:g})"})
        if alerts:
            with pg() as conn:
                insert_alerts(conn, alerts)

    return write


def process_events_direct(events: list[dict], conn=None) -> dict:
    """Process incoming streaming events directly into PostGIS without Kafka."""
    from src.streaming.city_events import validate
    from src.db.conn import direct_conn

    def _run(db_conn):
        restore_sensor_state(db_conn)
        valid, invalid = [], []
        for e in events:
            ok, reason = validate(e)
            if ok:
                r = dict(e)
                r["reject_reason"] = None
                r["ts"] = datetime.fromisoformat(r["event_time"].replace("Z", "+00:00"))
                r["topic"] = "direct"
                r["partition"] = 0
                r["offset"] = 0
                valid.append(r)
            else:
                invalid.append({"reject_reason": reason, "payload": json.dumps(e), "topic": "direct", "offset": 0})

        for r in valid:
            if state["max_event_time"] is None or r["ts"] > state["max_event_time"]:
                state["max_event_time"] = r["ts"]
            m = state["max_event_time_by_mode"]
            if r["data_mode"] not in m or r["ts"] > m[r["data_mode"]]:
                m[r["data_mode"]] = r["ts"]

        stored_new = 0
        with db_conn.transaction():
            for r in invalid:
                db_conn.execute("INSERT INTO stream_rejects (reason, payload, kafka_topic, kafka_offset) VALUES (%s,%s,%s,%s)",
                                (r["reject_reason"], r["payload"][:4000], r["topic"], r["offset"]))
            for r in valid:
                payload = {k: r.get(k) for k in ("severity", "persons_injured", "persons_killed", "involves", "parameter",
                                                  "value", "unit", "temperature_c", "precipitation_mm") if r.get(k) is not None}
                cur = db_conn.execute("""
                    INSERT INTO stream_events (event_id, event_type, data_origin, data_mode, event_time, entity_id,
                        area_id, geom, payload, kafka_topic, kafka_partition, kafka_offset)
                    VALUES (%s,%s,%s,%s,%s,%s,%s, CASE WHEN %s::float8 IS NULL THEN NULL
                            ELSE ST_SetSRID(ST_MakePoint(%s, %s), 4326) END, %s::jsonb, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING""",
                                      (r["event_id"], r["event_type"], r["data_origin"], r["data_mode"], r["ts"],
                                       r["entity_id"], r.get("area_id"), r.get("lon"), r.get("lon"), r.get("lat"), json.dumps(payload),
                                       r["topic"], r["partition"], r["offset"]))
                stored_new += cur.rowcount

        alerts_ev = insert_alerts(db_conn, event_rules(valid))
        alerts_stale = insert_alerts(db_conn, stale_rules(db_conn, valid))
        return {
            "total": len(events), "valid": len(valid), "invalid": len(invalid),
            "stored_new": stored_new, "duplicates": len(valid) - stored_new,
            "alerts": alerts_ev + alerts_stale
        }

    if conn is not None:
        return _run(conn)
    with direct_conn(autocommit=True) as c:
        return _run(c)


def write_status(st: str, queries: dict, error: str | None = None):
    payload = {"state": st, "heartbeat_utc": now(),
               **{k: v for k, v in state.items() if k not in ("max_event_time", "max_event_time_by_mode")},
               "max_event_time": state["max_event_time"].isoformat() if state["max_event_time"] else None,
               "max_event_time_by_mode": {k: v.isoformat() for k, v in state["max_event_time_by_mode"].items()},
               "rules": RULES, "error": error,
               "queries": {n: {"active": q.isActive, "progress": (q.lastProgress or {}).get("numInputRows"),
                               "rows_per_s": (q.lastProgress or {}).get("processedRowsPerSecond")}
                           for n, q in queries.items()}}
    STATUS.write_text(json.dumps(payload, default=str, indent=1), encoding="utf-8")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
    ap.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    ap.add_argument("--reset", action="store_true", help="delete checkpoints and sensor state first")
    a = ap.parse_args(argv)
    config.ensure_dirs()
    STOP.unlink(missing_ok=True)
    if a.reset:
        shutil.rmtree(CKPT, ignore_errors=True)
        with pg() as conn:
            conn.execute("TRUNCATE sensor_status")
    from pyspark.sql import functions as F

    from src.spark.common import get_spark

    spark = get_spark("GeoPulse-CityStream")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    queries: dict = {}
    try:
        with pg() as conn:
            restore_sensor_state(conn)
            baselines = {r[0]: {"mean": r[1], "sd": r[2]} for r in
                         conn.execute("SELECT area_id, mean_per_hour, sd_per_hour FROM incident_baselines")}
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
               .option("subscribe", ",".join(config.CITY_TOPICS.values()))
               .option("startingOffsets", a.starting_offsets).option("failOnDataLoss", "false").load())
        events = parse(raw)
        trig = {"processingTime": f"{RULES['stream']['trigger_seconds']} seconds"}
        queries["events"] = (events.writeStream.queryName("city_events").foreachBatch(write_events)
                             .option("checkpointLocation", str(CKPT / "events")).trigger(**trig).start())
        surge = (events.where((F.col("reject_reason").isNull()) & (F.col("event_type") == "incident")
                              & F.col("area_id").isNotNull())
                 .withWatermark("ts", RULES["stream"]["watermark"])
                 .dropDuplicatesWithinWatermark(["event_id"])
                 .groupBy(F.window("ts", f"{RULES['stream']['window_minutes']} minutes"), "area_id",
                          "data_origin", "data_mode")
                 .agg(F.count("*").alias("incidents"))
                 .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                         "area_id", "data_origin", "data_mode", "incidents"))
        queries["surge"] = (surge.writeStream.queryName("city_surge").outputMode("append")
                            .foreachBatch(make_surge_writer(baselines))
                            .option("checkpointLocation", str(CKPT / "surge")).trigger(**trig).start())
        print(f"city stream started: topics={list(config.CITY_TOPICS.values())} baselines={len(baselines)}", flush=True)
        while all(q.isActive for q in queries.values()):
            write_status("RUNNING", queries)
            if STOP.exists():
                for q in queries.values():
                    q.stop()
                break
            time.sleep(2)
        failed = [n for n, q in queries.items() if q.exception()]
        if failed:
            raise RuntimeError(f"query {failed[0]} failed: {queries[failed[0]].exception()}")
        write_status("STOPPED", queries)
        return 0
    except Exception as exc:
        write_status("FAILED", queries, f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1500:]}")
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    finally:
        STOP.unlink(missing_ok=True)
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
