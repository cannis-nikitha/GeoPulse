"""
GeoPulse system health checks.

Every check performs a real operation (file read, broker metadata request,
Thrift call, container inspection, artifact parse) - a component is never
reported healthy just because its Python package is installed.

States (ordered from best to worst):
  verified     - a real operation succeeded and its result was recorded
  running      - the process/service is up right now
  configured   - code and configuration exist, but it has not been run/verified
  unavailable  - the service could not be reached
  missing      - required input/artifact does not exist
  failed       - the last run reported an error
"""

from __future__ import annotations

import json
import socket
import time
from datetime import datetime, timezone
from pathlib import Path

from src import config
from src.ops import jobs

STATES = ("verified", "running", "configured", "unavailable", "missing", "failed")
HEARTBEAT_STALE_SECONDS = 45

SPARK_RUN_FILES = {
    "rdd": config.REPORTS_DIR / "spark_rdd_run.json",
    "sql": config.REPORTS_DIR / "spark_sql_run.json",
    "ml": config.REPORTS_DIR / "spark_ml_metrics.json",
}
PRODUCER_STATUS = config.STREAMING_DIR / "producer_status.json"
CONSUMER_STATUS = config.STREAMING_DIR / "consumer_status.json"
HBASE_VERIFICATION = config.REPORTS_DIR / "hbase_verification.json"


def _check(name: str, state: str, detail: str, guidance: str = "", **extra) -> dict:
    return {"name": name, "state": state, "detail": detail, "guidance": guidance,
            "checked_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), **extra}


def read_json(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def age_seconds(iso_ts: str | None) -> float | None:
    if not iso_ts:
        return None
    try:
        ts = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - ts).total_seconds()


def port_open(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _split_bootstrap(servers: str) -> tuple[str, int]:
    host, _, port = servers.split(",")[0].strip().rpartition(":")
    return host or "localhost", int(port or 9092)


# ------------------------------------------------------------------ data

def check_raw_data() -> dict:
    found = {n: (config.RAW_DIR / f) for n, f in config.RAW_FILES.items()}
    missing = [f.name for f in found.values() if not f.exists()]
    empty = [f.name for f in found.values() if f.exists() and f.stat().st_size == 0]
    size = sum(f.stat().st_size for f in found.values() if f.exists())
    if missing or empty:
        state = "missing"
        detail = f"missing: {missing or 'none'}; empty: {empty or 'none'}"
    else:
        state = "verified"
        detail = f"5/5 CSV files present ({size / 1e6:.0f} MB)"
    return _check("Raw CPCB data", state, detail,
                  "Download the Kaggle dataset 'Air Quality Data in India (2015-2020)' into data/raw/.")


def check_processed_data() -> dict:
    targets = [config.CITY_DAY_PARQUET, config.CITY_HOUR_PARQUET, config.STATION_DAY_PARQUET,
               config.STATIONS_PARQUET, config.STATION_HOUR_DIR]
    missing = [config.rel(t) for t in targets if not t.exists()]
    summary = read_json(config.REPORTS_DIR / "etl_quality_summary.json") or {}
    status = summary.get("status")
    if missing:
        return _check("Processed data (ETL)", "missing", f"missing outputs: {missing}",
                      "Run: python run_etl.py")
    if status == "FAILED":
        return _check("Processed data (ETL)", "failed", f"last ETL run {summary.get('run_id')} failed",
                      "See outputs/logs/ and re-run: python run_etl.py")
    rows = sum((s.get("output_rows") or 0) for s in summary.get("steps", {}).values())
    return _check("Processed data (ETL)", "verified" if status == "SUCCESS" else "configured",
                  f"ETL {status or 'unknown'} at {summary.get('completed_at_utc', '?')} - {rows:,} clean rows",
                  "Run: python run_etl.py", run_id=summary.get("run_id"))


def check_reports() -> dict:
    files = ["dataset_inspection_report.json", "etl_quality_summary.json", "etl_quality_summary.md"]
    missing = [f for f in files if not (config.REPORTS_DIR / f).exists()]
    if missing:
        return _check("ETL reports", "missing", f"missing: {missing}", "Run: python run_etl.py")
    return _check("ETL reports", "verified", f"{len(files)} reports in outputs/reports/")


def check_coordinates() -> dict:
    from src.spatial.haversine import load_city_reference

    ref, rep = load_city_reference()
    station_file = config.STATION_COORDINATES_FILE.exists()
    if rep.get("status") != "OK" or ref.empty:
        return _check("Map coordinates", "missing", "no city reference points",
                      "Run: python -m src.spatial.build_city_reference")
    detail = (f"{len(ref)} city reference points (GeoNames); station coordinates: "
              f"{'provided' if station_file else 'not provided - stations.csv has no lat/lon'}")
    return _check("Map coordinates", "verified", detail,
                  "Optional: add data/raw/station_coordinates.csv (see data/raw/README.md).")


# ------------------------------------------------------------------ services

def check_docker_spark() -> dict:
    state = jobs.container_state("geopulse-spark")
    runs = {k: read_json(p) for k, p in SPARK_RUN_FILES.items()}
    ok_runs = {k: r for k, r in runs.items() if r and r.get("status") == "SUCCESS"
               and str(r.get("engine", "")).startswith("Apache Spark")}
    run_note = ", ".join(f"{k.upper()} {r.get('completed_at_utc', '')[:16]}" for k, r in ok_runs.items()) or "none"
    if ok_runs:
        st = "verified"
    elif state == "running":
        st = "running"
    elif state is None:
        st = "unavailable"
    else:
        st = "configured"
    container = state or "not found"
    return _check("Apache Spark", st, f"container: {container}; verified runs: {run_note}",
                  "docker compose --profile spark up -d, then .\\scripts\\run_spark_jobs.ps1",
                  container=state, runs={k: bool(v) for k, v in ok_runs.items()})


def check_kafka(timeout_ms: int = 3000) -> dict:
    host, port = _split_bootstrap(config.KAFKA_BOOTSTRAP_SERVERS)
    if not port_open(host, port):
        return _check("Kafka broker", "unavailable", f"no listener on {host}:{port}",
                      "Start Docker Desktop, then: docker compose --profile stream up -d")
    try:
        from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition

        admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                                 request_timeout_ms=timeout_ms, client_id="geopulse-health")
        cluster = admin.describe_cluster()
        topics = admin.list_topics()
        admin.close()
        messages = None
        if config.KAFKA_TOPIC in topics:
            consumer = KafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                                     request_timeout_ms=max(timeout_ms, 10001),
                                     client_id="geopulse-health")
            parts = consumer.partitions_for_topic(config.KAFKA_TOPIC) or set()
            tps = [TopicPartition(config.KAFKA_TOPIC, p) for p in parts]
            begin, end = consumer.beginning_offsets(tps), consumer.end_offsets(tps)
            messages = sum(end[tp] - begin[tp] for tp in tps)
            consumer.close()
        brokers = len(cluster.get("brokers", []))
        detail = (f"{brokers} broker(s), cluster {cluster.get('cluster_id', '?')[:8]}…; topic "
                  f"'{config.KAFKA_TOPIC}': " + ("not created yet" if messages is None
                                                  else f"{messages:,} retained message(s)"))
        return _check("Kafka broker", "running", detail, topic_messages=messages,
                      topic_exists=messages is not None)
    except Exception as exc:  # metadata request failed although the port is open
        return _check("Kafka broker", "unavailable", f"port open but metadata request failed: {exc}",
                      "docker compose logs kafka")


def _heartbeat_check(name: str, path: Path, runtime_name: str, guidance: str) -> dict:
    status = read_json(path)
    alive = jobs.is_running(runtime_name)
    if not status:
        return _check(name, "running" if alive else "configured",
                      "process started, no heartbeat yet" if alive else "never run", guidance)
    age = age_seconds(status.get("heartbeat_utc"))
    fresh = age is not None and age < HEARTBEAT_STALE_SECONDS
    if status.get("state") == "FAILED":
        return _check(name, "failed", status.get("error", "failed"), guidance, status=status)
    if alive and fresh:
        return _check(name, "running", status.get("summary", "running"), guidance, status=status)
    detail = f"last state {status.get('state', '?')}, heartbeat {int(age or 0)}s ago"
    st = "verified" if status.get("processed_total", status.get("sent_total", 0)) else "configured"
    return _check(name, st, detail, guidance, status=status)


def check_producer() -> dict:
    return _heartbeat_check("Kafka replay producer", PRODUCER_STATUS, "producer",
                            "Start from Streaming Operations, or: python -m src.streaming.kafka_producer")


def check_streaming_query() -> dict:
    return _heartbeat_check("Spark Structured Streaming", CONSUMER_STATUS, "consumer",
                            "Start from Streaming Operations, or: .\\scripts\\start_streaming.ps1")


def check_hbase() -> dict:
    host, port = config.HBASE_HOST, config.HBASE_THRIFT_PORT
    verification = read_json(HBASE_VERIFICATION)
    if not port_open(host, port):
        return _check("HBase (Thrift)", "unavailable", f"no Thrift server on {host}:{port}",
                      "docker compose --profile legacy up -d (allow ~60 s to start)", verification=verification)
    try:
        import happybase

        conn = happybase.Connection(host, port, timeout=5000, autoconnect=False)
        conn.open()
        tables = [t.decode() for t in conn.tables()]
        conn.close()
    except Exception as exc:
        return _check("HBase (Thrift)", "unavailable", f"Thrift call failed: {exc}",
                      "docker compose logs hbase", verification=verification)
    has_table = config.HBASE_TABLE in tables
    if verification and verification.get("status") == "SUCCESS" and has_table:
        return _check("HBase (Thrift)", "verified",
                      f"table '{config.HBASE_TABLE}' present; put/get/scan verified at "
                      f"{verification.get('completed_at_utc', '?')[:16]}", verification=verification)
    return _check("HBase (Thrift)", "running",
                  f"Thrift reachable; tables: {tables or 'none'}",
                  "python -m src.storage.hbase_verify", verification=verification)


def check_model() -> dict:
    m = read_json(SPARK_RUN_FILES["ml"])
    if not m:
        return _check("Spark ML model artifacts", "missing", "no metrics file",
                      ".\\scripts\\run_spark_jobs.ps1 ml")
    if m.get("status") != "SUCCESS":
        return _check("Spark ML model artifacts", "failed", m.get("error", "last run failed"),
                      ".\\scripts\\run_spark_jobs.ps1 ml")
    best = m.get("best_model", "?")
    return _check("Spark ML model artifacts", "verified",
                  f"{m.get('engine')} - best model {best}, test {m.get('test_period', {}).get('start', '?')}"
                  f" → {m.get('test_period', {}).get('end', '?')}")


def run_all_checks() -> list[dict]:
    t0 = time.time()
    checks = [check_raw_data(), check_processed_data(), check_reports(), check_coordinates(),
              check_docker_spark(), check_kafka(), check_producer(), check_streaming_query(),
              check_hbase(), check_model()]
    for c in checks:
        c.setdefault("elapsed_total_s", round(time.time() - t0, 2))
    return checks
