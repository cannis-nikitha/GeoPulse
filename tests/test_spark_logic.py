"""
Spark-side tests: streaming validation, window aggregation and ML feature leakage.

PySpark is not installed on the Windows host, so these are skipped there and run
inside the Spark container:
    docker compose exec spark python3 -m pytest tests/test_spark_logic.py -q
"""

import json
from datetime import date, datetime

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.spark.spark_ml_demo import build_features  # noqa: E402
from src.streaming.spark_streaming_consumer import parse_and_validate, window_aggregates  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("geopulse-tests")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.sql.session.timeZone", "Asia/Kolkata").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def good(**over):
    e = {"schema_version": 1, "event_id": "city_hour:Delhi:2020060110", "data_mode": "HISTORICAL_REPLAY",
         "source_type": "city", "entity_id": "Delhi", "city": "Delhi", "station_id": None,
         "observed_at": "2020-06-01T10:00:00+05:30", "aqi": 150.0, "pm25": 60.0, "no2": 20.0,
         "aqi_category": "Moderate", "source_file": "city_hour.csv", "source_line": 10}
    e.update(over)
    return e


def kafka_frame(spark, payloads):
    rows = [(b"k", p.encode() if isinstance(p, str) else json.dumps(p).encode(), "t", 0, i, datetime(2026, 1, 1))
            for i, p in enumerate(payloads)]
    return spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, offset long, "
                                       "timestamp timestamp")


def test_parse_and_validate_reasons(spark):
    no_version = good()
    no_version.pop("schema_version")
    no_type = good()
    no_type.pop("source_type")
    payloads = [good(), "{oops", no_version, no_type, good(aqi=-5.0), good(observed_at="yesterday"),
                good(aqi=None, pm25=None, no2=None), good(aqi_category="Hazardous"), good(data_mode="LIVE")]
    out = parse_and_validate(kafka_frame(spark, payloads)).orderBy("offset").select("reject_reason").collect()
    reasons = [r[0] for r in out]
    assert reasons == [None, "unparseable JSON", "unsupported schema_version", "invalid source_type",
                       "measurement outside valid range", "invalid observed_at", "no measurements",
                       "unknown aqi_category", "unexpected data_mode"]


def test_event_time_respects_offset(spark):
    out = parse_and_validate(kafka_frame(spark, [good(observed_at="2020-06-01T10:00:00+05:30")]))
    utc = out.select(F.date_format(F.to_utc_timestamp("event_time", "Asia/Kolkata"), "HH:mm")).first()[0]
    assert utc == "04:30"


def test_window_aggregates_tumbling_hour(spark):
    events = [good(observed_at="2020-06-01T10:05:00+05:30", aqi=100.0, pm25=40.0),
              good(observed_at="2020-06-01T10:55:00+05:30", aqi=200.0, pm25=80.0),
              good(observed_at="2020-06-01T11:10:00+05:30", aqi=300.0, pm25=90.0),
              good(entity_id="Mumbai", observed_at="2020-06-01T10:30:00+05:30", aqi=50.0, pm25=10.0)]
    parsed = parse_and_validate(kafka_frame(spark, events)).where("reject_reason IS NULL")
    win = window_aggregates(parsed).withColumn("start_ist", F.date_format("window_start", "HH:mm"))
    rows = {(r.entity_id, r.start_ist): r for r in win.collect()}   # formatted in the IST session timezone
    delhi_10 = rows[("Delhi", "10:00")]
    assert delhi_10.event_count == 2 and delhi_10.avg_aqi == 150.0 and delhi_10.max_pm25 == 80.0
    assert rows[("Delhi", "11:00")].event_count == 1
    assert rows[("Mumbai", "10:00")].avg_aqi == 50.0


def _city_day(spark, days):
    rows = [("A", d, aqi, 10.0, 20.0, 5.0, 3.0, 1.0, 30.0) for d, aqi in days]
    return spark.createDataFrame(rows, "City string, Date date, AQI double, `PM2.5` double, PM10 double, "
                                       "NO2 double, SO2 double, CO double, O3 double")


def test_ml_features_use_only_past_and_exact_calendar_days(spark):
    # 2020-01-03 is missing on purpose
    days = [(date(2020, 1, 1), 100.0), (date(2020, 1, 2), 110.0), (date(2020, 1, 4), 130.0),
            (date(2020, 1, 5), 140.0), (date(2020, 1, 8), 170.0)]
    feats = {r.d: r for r in build_features(spark, _city_day(spark, days)).collect()}
    # target is the NEXT calendar day only: Jan 2 -> Jan 3 is missing, so Jan 2 is not a training row
    assert date(2020, 1, 2) not in feats
    r = feats[date(2020, 1, 4)]
    assert r.target == 140.0                       # Jan 5
    assert r.aqi_lag1 is None                      # Jan 3 missing: no row-shift fallback to Jan 2
    assert r.aqi_lag2 == 110.0                     # Jan 2
    assert r.aqi_roll7 == pytest.approx((100 + 110 + 130) / 3)   # past/present only, never Jan 5
    assert feats[date(2020, 1, 1)].target == 110.0
