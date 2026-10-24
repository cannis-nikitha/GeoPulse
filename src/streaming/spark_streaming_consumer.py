"""
GeoPulse Spark Structured Streaming consumer (runs in the `spark` container).

Kafka topic --> from_json(explicit schema) --> validation
   |-- query "events":  valid events   -> Parquet  outputs/streaming/events/
   |                    invalid events -> JSON     outputs/streaming/invalid/   (with rejection reason)
   |                    valid events   -> HBase    air_quality                  (optional, --hbase)
   '-- query "windows": 1-hour tumbling windows per entity on event time, 2-hour watermark,
                        append mode     -> Parquet  outputs/streaming/windows/
                                        -> HBase    air_quality_windows          (optional, --hbase)
Both queries are checkpointed under outputs/streaming/checkpoints/.
A heartbeat with query progress and throughput is written every 2 s to
outputs/streaming/consumer_status.json. Creating outputs/runtime/consumer.stop
stops both queries gracefully.

Run:  docker compose exec spark spark-submit src/streaming/spark_streaming_consumer.py --hbase
      (the dashboard / scripts/start_streaming.ps1 do this for you)
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.etl.schema import AQI_CATEGORY_ORDER
from src.spark.common import get_spark
from src.streaming.event_schema import DATA_MODE, FIELD_RANGES, MEASURE_FIELDS, SCHEMA_VERSION

OUT = config.STREAMING_DIR
EVENTS_DIR, INVALID_DIR, WINDOWS_DIR = OUT / "events", OUT / "invalid", OUT / "windows"
CHECKPOINTS = OUT / "checkpoints"
STATUS = OUT / "consumer_status.json"
STOP = config.RUNTIME_DIR / "consumer.stop"
WINDOW = "1 hour"
WATERMARK = "2 hours"

state = {"valid_total": 0, "invalid_total": 0, "hbase_events": 0, "hbase_windows": 0, "windows_total": 0,
         "latest_event_time": None, "hbase_error": None, "invalid_reasons": {}, "last_active": {}}
recent_batches: deque = deque(maxlen=30)


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def event_schema():
    from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType, StringType,
                                   StructField, StructType)

    fields = [StructField("schema_version", IntegerType()), StructField("event_id", StringType()),
              StructField("data_mode", StringType()), StructField("source_type", StringType()),
              StructField("entity_id", StringType()), StructField("city", StringType()),
              StructField("station_id", StringType()), StructField("observed_at", StringType()),
              StructField("aqi_category", StringType()), StructField("source_file", StringType()),
              StructField("source_line", LongType()), StructField("replay_seq", LongType()),
              StructField("replayed_at_utc", StringType()), StructField("test_injection", BooleanType())]
    fields += [StructField(f, DoubleType()) for f in MEASURE_FIELDS.values()]
    return StructType(fields)


def parse_and_validate(raw):
    """Kafka rows -> parsed columns + `reject_reason` (null when the event is valid)."""
    from pyspark.sql import functions as F

    parsed = raw.select(F.col("key").cast("string").alias("kafka_key"),
                        F.col("value").cast("string").alias("payload"),
                        "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"))
    parsed = parsed.withColumn("e", F.from_json("payload", event_schema(), {"mode": "PERMISSIVE"}))
    parsed = parsed.select("*", "e.*").drop("e")
    parsed = parsed.withColumn("event_time", F.to_timestamp("observed_at"))
    measures = list(MEASURE_FIELDS.values())
    any_measure = F.greatest(*[F.col(m).isNotNull().cast("int") for m in measures]) == 1
    out_of_range = F.lit(False)
    for field, (lo, hi) in FIELD_RANGES.items():
        cond = (F.col(field) < F.lit(lo))
        if hi != float("inf"):
            cond = cond | (F.col(field) > F.lit(hi))
        out_of_range = out_of_range | F.coalesce(cond, F.lit(False))
    def bad(cond):  # NULL comparisons must count as failures, not silently pass
        return F.coalesce(cond, F.lit(True))

    reason = (F.when(F.col("schema_version").isNull() & F.col("entity_id").isNull(), "unparseable JSON")
              .when(bad(F.col("schema_version") != SCHEMA_VERSION), "unsupported schema_version")
              .when(bad(F.col("data_mode") != DATA_MODE), "unexpected data_mode")
              .when(F.col("entity_id").isNull(), "missing entity_id")
              .when(bad(~F.col("source_type").isin("city", "station")), "invalid source_type")
              .when(F.col("event_time").isNull(), "invalid observed_at")
              .when(out_of_range, "measurement outside valid range")
              .when(~any_measure, "no measurements")
              .when(F.col("aqi_category").isNotNull() & ~F.col("aqi_category").isin(*AQI_CATEGORY_ORDER),
                    "unknown aqi_category"))
    return parsed.withColumn("reject_reason", reason)


def hbase_adapter(enabled: bool):
    if not enabled:
        return None
    try:
        from src.storage.hbase_adapter import HBaseAdapter

        hb = HBaseAdapter(host=os.environ.get("HBASE_HOST", config.HBASE_HOST)).connect()
        hb.ensure_tables()
        return hb
    except Exception as exc:  # streaming continues; status shows the HBase error
        state["hbase_error"] = f"{type(exc).__name__}: {exc}"
        return None


def make_event_writer(hb):
    from pyspark.sql import functions as F

    def write(batch_df, batch_id: int):
        batch_df.persist()
        valid = batch_df.where(F.col("reject_reason").isNull())
        invalid = batch_df.where(F.col("reject_reason").isNotNull())
        n_valid, n_invalid = valid.count(), invalid.count()
        if n_valid:
            (valid.drop("payload", "reject_reason").withColumn("ingested_at_utc", F.current_timestamp())
                  .write.mode("append").parquet(str(EVENTS_DIR)))
            latest = valid.agg(F.max("observed_at")).first()[0]
            if latest and (state["latest_event_time"] is None or latest > state["latest_event_time"]):
                state["latest_event_time"] = latest
            if hb is not None:
                try:
                    rows = [r.asDict() for r in valid.select(
                        "source_type", "entity_id", "observed_at", "city", "station_id", "aqi_category",
                        "source_file", "source_line", "data_mode", "event_id", *MEASURE_FIELDS.values()).collect()]
                    state["hbase_events"] += hb.put_events(rows)
                except Exception as exc:
                    state["hbase_error"] = f"{type(exc).__name__}: {exc}"
        if n_invalid:
            (invalid.select("payload", "reject_reason", "topic", "partition", "offset", "kafka_ts")
                    .write.mode("append").json(str(INVALID_DIR)))
            for r in invalid.groupBy("reject_reason").count().collect():
                state["invalid_reasons"][r[0]] = state["invalid_reasons"].get(r[0], 0) + r[1]
        state["valid_total"] += n_valid
        state["invalid_total"] += n_invalid
        recent_batches.appendleft({"batch_id": batch_id, "valid": n_valid, "invalid": n_invalid,
                                   "at_utc": now_utc()})
        batch_df.unpersist()

    return write


def make_window_writer(hb):
    from pyspark.sql import functions as F

    def write(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        out = batch_df.withColumn("processed_at_utc", F.date_format(F.current_timestamp(),
                                                                   "yyyy-MM-dd'T'HH:mm:ssXXX"))
        out.write.mode("append").parquet(str(WINDOWS_DIR))
        n = out.count()
        state["windows_total"] += n
        if hb is not None:
            try:
                rows = [r.asDict() for r in out.select(
                    "source_type", "entity_id",
                    F.date_format("window_start", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("window_start"),
                    F.date_format("window_end", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("window_end"),
                    "event_count", "avg_aqi", "max_aqi", "avg_pm25", "max_pm25", "avg_no2",
                    "processed_at_utc").collect()]
                state["hbase_windows"] += hb.put_windows(rows)
            except Exception as exc:
                state["hbase_error"] = f"{type(exc).__name__}: {exc}"

    return write


def progress(q) -> dict | None:
    p = q.lastProgress
    if not p:
        return None
    return {k: p.get(k) for k in ("batchId", "numInputRows", "inputRowsPerSecond", "processedRowsPerSecond",
                                  "timestamp")} | {"watermark": (p.get("eventTime") or {}).get("watermark")}


def write_status(st: str, queries: dict, args, error: str | None = None) -> None:
    for name, q in queries.items():
        pr = progress(q)
        if pr and pr.get("numInputRows"):
            state["last_active"][name] = pr
    payload = {
        "state": st, "heartbeat_utc": now_utc(), "started_at_utc": args.started,
        "engine": f"Apache Spark {args.spark_version} Structured Streaming",
        "bootstrap": args.bootstrap, "topic": args.topic, "starting_offsets": args.starting_offsets,
        "window": WINDOW, "watermark": WATERMARK, "hbase_enabled": args.hbase,
        "processed_total": state["valid_total"] + state["invalid_total"],
        "valid_total": state["valid_total"], "invalid_total": state["invalid_total"],
        "invalid_reasons": state["invalid_reasons"], "windows_emitted": state["windows_total"],
        "hbase_rows_written": {"air_quality": state["hbase_events"], "air_quality_windows": state["hbase_windows"]},
        "hbase_error": state["hbase_error"], "latest_event_time": state["latest_event_time"],
        "queries": {name: {"active": q.isActive, "progress": progress(q),
                           "last_active_progress": state["last_active"].get(name)}
                    for name, q in queries.items()},
        "recent_batches": list(recent_batches)[:10], "error": error,
        "summary": f"{state['valid_total']:,} valid / {state['invalid_total']:,} invalid events, "
                   f"{state['windows_total']:,} windows",
    }
    config.ensure_dirs()
    STATUS.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="GeoPulse Structured Streaming consumer")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
    p.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", config.KAFKA_TOPIC))
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    p.add_argument("--trigger-seconds", type=int, default=5)
    p.add_argument("--hbase", action="store_true", help="also write events and windows to HBase")
    p.add_argument("--reset", action="store_true", help="delete sinks and checkpoints before starting")
    args = p.parse_args(argv)
    args.started = now_utc()
    STOP.unlink(missing_ok=True)

    if args.reset:
        import shutil
        for d in (EVENTS_DIR, INVALID_DIR, WINDOWS_DIR, CHECKPOINTS):
            shutil.rmtree(d, ignore_errors=True)

    spark = get_spark("GeoPulse-StructuredStreaming")
    args.spark_version = spark.version
    queries: dict = {}
    try:
        from pyspark.sql import functions as F

        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", args.bootstrap)
               .option("subscribe", args.topic)
               .option("startingOffsets", args.starting_offsets)
               .option("failOnDataLoss", "false")
               .load())
        events = parse_and_validate(raw)
        hb = hbase_adapter(args.hbase)
        trigger = {"processingTime": f"{args.trigger_seconds} seconds"}

        queries["events"] = (events.writeStream.queryName("geopulse_events")
                             .foreachBatch(make_event_writer(hb))
                             .option("checkpointLocation", str(CHECKPOINTS / "events"))
                             .trigger(**trigger).start())

        windows = (events.where(F.col("reject_reason").isNull())
                   .withWatermark("event_time", WATERMARK)
                   .groupBy(F.window("event_time", WINDOW), "source_type", "entity_id")
                   .agg(F.count("*").alias("event_count"),
                        F.round(F.avg("aqi"), 1).alias("avg_aqi"), F.max("aqi").alias("max_aqi"),
                        F.round(F.avg("pm25"), 1).alias("avg_pm25"), F.max("pm25").alias("max_pm25"),
                        F.round(F.avg("no2"), 1).alias("avg_no2"))
                   .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                           "source_type", "entity_id", "event_count", "avg_aqi", "max_aqi",
                           "avg_pm25", "max_pm25", "avg_no2"))
        queries["windows"] = (windows.writeStream.queryName("geopulse_windows").outputMode("append")
                              .foreachBatch(make_window_writer(hb))
                              .option("checkpointLocation", str(CHECKPOINTS / "windows"))
                              .trigger(**trigger).start())

        print(f"Structured Streaming started: topic={args.topic} bootstrap={args.bootstrap} "
              f"window={WINDOW} watermark={WATERMARK} hbase={'on' if hb else 'off'}")
        while all(q.isActive for q in queries.values()):
            write_status("RUNNING", queries, args)
            if STOP.exists():
                print("Stop requested - stopping queries gracefully")
                for q in queries.values():
                    q.stop()
                break
            time.sleep(2)
        failed = [n for n, q in queries.items() if q.exception()]
        if failed:
            raise RuntimeError(f"query {failed[0]} failed: {queries[failed[0]].exception()}")
        write_status("STOPPED", queries, args)
        return 0
    except Exception as exc:
        write_status("FAILED", queries, args, error=f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1500:]}")
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    finally:
        STOP.unlink(missing_ok=True)
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
