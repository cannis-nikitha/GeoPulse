"""
GeoPulse Kafka replay producer.

Replays HISTORICAL hourly CPCB observations (2015-2020) from the cleaned
city_hour Parquet as schema-v1 JSON events into a Kafka topic, in event-time
order, at a configurable interval. Every event carries
data_mode="HISTORICAL_REPLAY"; observed_at is the original IST observation
time and replayed_at_utc is the wall-clock publish time.

If the broker is unreachable the producer exits with an error - there is no
silent file fallback.

Usage (host, Kafka on localhost:9092):
  python -m src.streaming.kafka_producer --start 2020-06-01 --end 2020-06-08 --interval 0.2
  python -m src.streaming.kafka_producer --city Delhi --limit 500 --inject-malformed 50

A graceful stop is requested by creating outputs/runtime/producer.stop
(the dashboard's Stop button does this).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd

from src import config
from src.ops.jobs import stop_flag
from src.streaming.event_schema import build_event, stamp_for_replay, validate_event

STATUS = config.STREAMING_DIR / "producer_status.json"
RECENT = config.STREAMING_DIR / "producer_recent.json"


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def load_events(city: str | None, start: str | None, end: str | None) -> list[dict]:
    filters = [("City", "==", city)] if city else None
    df = pd.read_parquet(config.CITY_HOUR_PARQUET, filters=filters)
    if start:
        df = df[df["Datetime"] >= pd.Timestamp(start)]
    if end:
        df = df[df["Datetime"] < pd.Timestamp(end) + pd.Timedelta(days=1)]
    df = df.sort_values(["Datetime", "City"], kind="stable")
    return [build_event(r, "city_hour") for r in df.to_dict("records")]


def malformed_payload(i: int) -> bytes:
    """Deliberately invalid test messages (clearly marked) to exercise the consumer's invalid sink."""
    variants = [
        b"{not valid json",
        json.dumps({"schema_version": 1, "event_id": f"test:{i}", "data_mode": "HISTORICAL_REPLAY",
                    "source_type": "city", "entity_id": "TEST", "observed_at": "not-a-time",
                    "aqi": 120, "test_injection": True}).encode(),
        json.dumps({"schema_version": 1, "event_id": f"test:{i}", "data_mode": "HISTORICAL_REPLAY",
                    "source_type": "city", "entity_id": "TEST", "observed_at": "2020-06-01T10:00:00+05:30",
                    "aqi": -50, "test_injection": True}).encode(),
    ]
    return variants[i % len(variants)]


class Producer:
    def __init__(self, args):
        self.args = args
        self.stats = {"sent": 0, "acked": 0, "failed": 0, "invalid_skipped": 0, "malformed_injected": 0}
        self.recent: deque = deque(maxlen=40)
        self.last_error: str | None = None
        self.t0 = time.time()

    def _ok(self, _meta):
        self.stats["acked"] += 1

    def _err(self, exc):
        self.stats["failed"] += 1
        self.last_error = repr(exc)

    def status(self, state: str, **extra) -> None:
        elapsed = max(time.time() - self.t0, 1e-6)
        payload = {
            "state": state, "heartbeat_utc": now_utc(), "started_at_utc": self.started,
            "topic": self.args.topic, "bootstrap": self.args.bootstrap, "data_mode": "HISTORICAL_REPLAY",
            "filter": {"city": self.args.city, "start": self.args.start, "end": self.args.end},
            "interval_seconds": self.args.interval, "planned_events": self.planned,
            "sent_total": self.stats["sent"], "acked_total": self.stats["acked"],
            "failed_total": self.stats["failed"], "invalid_skipped": self.stats["invalid_skipped"],
            "malformed_injected": self.stats["malformed_injected"],
            "measured_rate_eps": round(self.stats["sent"] / elapsed, 2),
            "last_observed_at": self.last_observed, "last_event_id": self.last_event_id,
            "last_error": self.last_error,
            "summary": f"{self.stats['sent']:,}/{self.planned:,} events sent, {self.stats['acked']:,} acked",
            **extra,
        }
        STATUS.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        RECENT.write_text(json.dumps(list(self.recent), indent=1), encoding="utf-8")

    def run(self) -> int:
        from kafka import KafkaProducer
        from kafka.errors import KafkaError

        from src.streaming.kafka_admin import ensure_topic

        config.ensure_dirs()
        self.started = now_utc()
        self.last_observed = self.last_event_id = None
        events = load_events(self.args.city, self.args.start, self.args.end)
        if self.args.limit:
            events = events[: self.args.limit]
        self.planned = len(events)
        print(f"Loaded {self.planned:,} historical events (city={self.args.city or 'all'}, "
              f"{self.args.start or 'begin'} -> {self.args.end or 'end'})")
        if not events:
            self.status("FAILED", error="no events match the filter")
            return 2
        try:
            producer = KafkaProducer(bootstrap_servers=self.args.bootstrap, acks="all", linger_ms=5,
                                     retries=3, request_timeout_ms=10000, max_block_ms=10000)
            ensure_topic(self.args.topic, self.args.bootstrap)
            producer.partitions_for(self.args.topic)   # forces a metadata round-trip
        except KafkaError as exc:
            msg = f"Kafka broker not reachable at {self.args.bootstrap}: {exc!r}"
            print(msg, file=sys.stderr)
            self.status("FAILED", error=msg)
            return 3

        stop = stop_flag("producer")
        state = "COMPLETED"
        self.status("RUNNING")
        last_beat = time.time()
        for seq, event in enumerate(events, start=1):
            if stop.exists():
                state = "STOPPED"
                break
            ok, reason = validate_event(event)
            if not ok:
                self.stats["invalid_skipped"] += 1
                continue
            stamped = stamp_for_replay(event, seq)
            fut = producer.send(self.args.topic, key=stamped["entity_id"].encode("utf-8"),
                                value=json.dumps(stamped).encode("utf-8"))
            fut.add_callback(self._ok).add_errback(self._err)
            self.stats["sent"] += 1
            self.last_observed = stamped["observed_at"]
            self.last_event_id = stamped["event_id"]
            self.recent.appendleft({k: stamped.get(k) for k in
                                    ("replay_seq", "event_id", "entity_id", "observed_at", "aqi",
                                     "aqi_category", "pm25", "replayed_at_utc")})
            if self.args.inject_malformed and seq % self.args.inject_malformed == 0:
                producer.send(self.args.topic, key=b"TEST", value=malformed_payload(seq))
                self.stats["malformed_injected"] += 1
            if time.time() - last_beat > 1.0:
                self.status("RUNNING")
                last_beat = time.time()
            if self.args.interval > 0:
                time.sleep(self.args.interval)
        producer.flush(timeout=30)
        producer.close()
        self.status(state)
        stop.unlink(missing_ok=True)
        print(f"{state}: sent {self.stats['sent']:,}, acked {self.stats['acked']:,}, "
              f"failed {self.stats['failed']:,}, malformed test messages {self.stats['malformed_injected']}")
        return 0 if self.stats["failed"] == 0 else 1


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="GeoPulse historical replay producer (Kafka)")
    p.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP_SERVERS)
    p.add_argument("--topic", default=config.KAFKA_TOPIC)
    p.add_argument("--city", default=None, help="replay one city only (default: all 26)")
    p.add_argument("--start", default="2020-06-01", help="first observation date (IST), YYYY-MM-DD")
    p.add_argument("--end", default="2020-06-07", help="last observation date (IST), YYYY-MM-DD")
    p.add_argument("--interval", type=float, default=config.REPLAY_INTERVAL_SECONDS,
                   help="seconds to wait between events (0 = as fast as possible)")
    p.add_argument("--limit", type=int, default=0, help="maximum events (0 = no limit)")
    p.add_argument("--inject-malformed", type=int, default=0, metavar="N",
                   help="also send one clearly-marked malformed test message every N events")
    return p.parse_args(argv)


if __name__ == "__main__":
    sys.exit(Producer(parse_args()).run())
