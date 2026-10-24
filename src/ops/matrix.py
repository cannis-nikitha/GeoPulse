"""Architecture component states and the academic requirement matrix, derived from real artifacts."""

from __future__ import annotations

from src import config
from src.ops import health


def _report_ok(name: str) -> tuple[bool, dict | None]:
    r = health.read_json(config.REPORTS_DIR / name)
    return bool(r and r.get("status") == "SUCCESS"), r


def _sink_has_rows(sub: str) -> bool:
    d = config.STREAMING_DIR / sub
    return d.exists() and any(d.glob("*.parquet"))


def component_states(checks: list[dict]) -> dict[str, dict]:
    by = {c["name"]: c for c in checks}
    rdd_ok, rdd = _report_ok("spark_rdd_run.json")
    sql_ok, sql = _report_ok("spark_sql_run.json")
    prod = health.read_json(health.PRODUCER_STATUS) or {}
    cons = health.read_json(health.CONSUMER_STATUS) or {}

    def st(state, detail):
        return {"state": state, "detail": detail}

    kafka = by.get("Kafka broker", {})
    producer = by.get("Kafka replay producer", {})
    if producer.get("state") == "running":
        kafka_state = "running"
    elif prod.get("acked_total") and kafka.get("state") == "running":
        kafka_state = "verified"
    else:
        kafka_state = kafka.get("state", "unavailable")
    streaming = by.get("Spark Structured Streaming", {})
    windows_state = ("running" if streaming.get("state") == "running" else
                     "verified" if _sink_has_rows("windows") else "configured")
    return {
        "sources": st(by["Raw CPCB data"]["state"], by["Raw CPCB data"]["detail"]),
        "etl": st(by["Processed data (ETL)"]["state"], by["Processed data (ETL)"]["detail"]),
        "spark_batch": st("verified" if rdd_ok and sql_ok else ("failed" if (rdd or sql) and not (rdd_ok and sql_ok)
                                                                 else "configured"),
                          f"RDD: {rdd.get('status') if rdd else 'not run'} · SQL: {sql.get('status') if sql else 'not run'}"),
        "kafka": st(kafka_state, f"{kafka.get('detail', '')}; producer acked {prod.get('acked_total', 0):,} events"),
        "streaming": st(streaming.get("state", "configured"), streaming.get("detail", "")),
        "windows": st(windows_state, f"{cons.get('windows_emitted', 0):,} windows emitted in last consumer run"),
        "hbase": st(by["HBase (Thrift)"]["state"], by["HBase (Thrift)"]["detail"]),
        "dashboard": st("running", "Streamlit app serving this page"),
        "ml": st(by["Spark ML model artifacts"]["state"], by["Spark ML model artifacts"]["detail"]),
    }


def requirement_matrix(checks: list[dict]) -> list[dict]:
    comp = component_states(checks)
    pytest_ok, pytest_r = _report_ok("pytest_summary.json")
    insp = (config.REPORTS_DIR / "dataset_inspection_report.json").exists()
    rdd_ok, _ = _report_ok("spark_rdd_run.json")
    sql_ok, _ = _report_ok("spark_sql_run.json")
    ml_ok, _ = _report_ok("spark_ml_metrics.json")
    hb_ok, _ = _report_ok("hbase_verification.json")
    cons = health.read_json(health.CONSUMER_STATUS) or {}
    prod = health.read_json(health.PRODUCER_STATUS) or {}

    def v(ok: bool, fallback: str = "configured") -> str:
        return "verified" if ok else fallback

    return [
        {"Requirement": "Dataset inspection (5 CSVs, schemas, missing, duplicates)",
         "Source files": "src/etl/inspect_dataset.py", "Command": "python run_etl.py",
         "Expected output": "outputs/reports/dataset_inspection_report.md/.json", "Status": v(insp, "missing")},
        {"Requirement": "Python ETL: validation, dedupe, IST timestamps, provenance",
         "Source files": "src/etl/schema.py, cleaner.py, pipeline.py", "Command": "python run_etl.py",
         "Expected output": "data/processed/*.parquet, etl_quality_summary.md, outputs/logs/etl_*.log",
         "Status": comp["etl"]["state"]},
        {"Requirement": "Spark RDD: map, filter, reduceByKey, count, take, collect",
         "Source files": "src/spark/spark_rdd_demo.py", "Command": ".\\scripts\\run_spark_jobs.ps1 rdd",
         "Expected output": "outputs/tables/rdd_city_pm25_summary.csv, spark_rdd_run.json", "Status": v(rdd_ok)},
        {"Requirement": "Spark SQL: DataFrame, schema, temp views, SQL aggregations",
         "Source files": "src/spark/spark_sql_demo.py", "Command": ".\\scripts\\run_spark_jobs.ps1 sql",
         "Expected output": "outputs/tables/spark_sql_*.csv, spark_sql_monthly_city.parquet", "Status": v(sql_ok)},
        {"Requirement": "Spark ML: chronological split, baseline, MAE/RMSE/R²",
         "Source files": "src/spark/spark_ml_demo.py", "Command": ".\\scripts\\run_spark_jobs.ps1 ml",
         "Expected output": "outputs/reports/spark_ml_metrics.json, outputs/tables/spark_ml_predictions.csv",
         "Status": v(ml_ok)},
        {"Requirement": "Kafka producer: validated JSON replay events, configurable topic/interval",
         "Source files": "src/streaming/event_schema.py, kafka_producer.py, kafka_admin.py",
         "Command": ".\\scripts\\start_streaming.ps1", "Expected output": "events on topic geopulse-air-quality",
         "Status": v(bool(prod.get("acked_total")) and prod.get("failed_total", 0) == 0, comp["kafka"]["state"])},
        {"Requirement": "Spark Structured Streaming: schema, invalid split, windows, checkpoints",
         "Source files": "src/streaming/spark_streaming_consumer.py", "Command": ".\\scripts\\start_streaming.ps1",
         "Expected output": "outputs/streaming/{events,invalid,windows,checkpoints}/",
         "Status": "running" if comp["streaming"]["state"] == "running" else v(bool(cons.get("valid_total")))},
        {"Requirement": "HBase wide-column storage: schema, adapter, put/get/scan",
         "Source files": "src/storage/hbase_schema.py, hbase_adapter.py, hbase_verify.py",
         "Command": "python -m src.storage.hbase_verify", "Expected output": "outputs/reports/hbase_verification.json",
         "Status": v(hb_ok, comp["hbase"]["state"])},
        {"Requirement": "Spatial analysis: cited coordinates, validation, Haversine",
         "Source files": "src/spatial/haversine.py, build_city_reference.py",
         "Command": "python -m src.spatial.build_city_reference", "Expected output":
             "data/reference/city_reference_points.csv", "Status": v(config.CITY_REFERENCE_FILE.exists(), "missing")},
        {"Requirement": "Interactive dashboard (8 pages)", "Source files": "app/streamlit_app.py, app/views/*.py",
         "Command": ".\\scripts\\start_dashboard.ps1", "Expected output": "http://localhost:8501", "Status": "running"},
        {"Requirement": "Automated tests", "Source files": "tests/*.py", "Command": "python -m pytest",
         "Expected output": (f"{pytest_r['passed']} passed, {pytest_r['failed']} failed" if pytest_r
                             else "outputs/reports/pytest_summary.json"),
         "Status": v(pytest_ok, "failed" if pytest_r else "configured")},
    ]
