"""
GeoPulse - Kafka & Streaming Event Producer
Replays historical hourly records as real-time JSON event streams.
Labels all records explicitly as REPLAYED HISTORICAL DATA.
"""

import os
import sys
import json
import time
import socket
import argparse
from pathlib import Path
from datetime import datetime

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.streaming.event_schema import validate_streaming_event, enrich_with_replay_metadata

INPUT_EVENTS_PATH = PROJECT_ROOT / "data" / "processed" / "streaming_sample_events.json"
STREAM_OUTPUT_DIR = PROJECT_ROOT / "outputs" / "streaming"
STREAM_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
ACTIVE_STREAM_FILE = STREAM_OUTPUT_DIR / "events_stream.jsonl"
STATUS_FILE = STREAM_OUTPUT_DIR / "producer_status.json"


def check_kafka_broker(host="localhost", port=9092) -> bool:
    """Checks if Kafka broker port is open."""
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except (socket.timeout, ConnectionRefusedError, OSError):
        return False


def run_producer(replay_rate_hz=2.0, max_events=100, city_filter=None, kafka_topic="geopulse-air-quality"):
    print("=" * 65)
    print(" GeoPulse: Streaming Replay Producer")
    print(" Mode: REPLAYED HISTORICAL DATA (Explicit Simulation)")
    print(f" Target Replay Frequency: {replay_rate_hz} Hz ({1.0/replay_rate_hz:.2f}s delay/event)")
    print("=" * 65)

    if not INPUT_EVENTS_PATH.exists():
        print(f"[ERROR] Source events not found at {INPUT_EVENTS_PATH}. Run ETL first.")
        return

    # Check Kafka broker
    kafka_available = check_kafka_broker()
    kafka_producer = None
    if kafka_available:
        try:
            from kafka import KafkaProducer
            kafka_producer = KafkaProducer(
                bootstrap_servers=["localhost:9092"],
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print(" [CONNECTED] Connected to Apache Kafka Broker on localhost:9092")
        except Exception as e:
            print(f" [INFO] Kafka client library unavailable or connection failed ({e}). Using File-Sink Buffer.")
            kafka_available = False
    else:
        print(" [NOT CONNECTED] Kafka broker not found on localhost:9092.")
        print(" Streaming events will be delivered to local persistent streaming sink:")
        print(f" -> {ACTIVE_STREAM_FILE.relative_to(PROJECT_ROOT)}")

    # Load events
    events = []
    with open(INPUT_EVENTS_PATH, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                evt = json.loads(line)
                if city_filter:
                    if evt.get("City", "").lower() == city_filter.lower():
                        events.append(evt)
                else:
                    events.append(evt)

    print(f" Loaded {len(events):,} source events for replay.")
    delay_between_events = 1.0 / max(0.1, replay_rate_hz)

    emitted_count = 0
    rejected_count = 0
    start_time = time.time()

    # Clear previous stream file for clean session
    with open(ACTIVE_STREAM_FILE, "w", encoding="utf-8") as f:
        pass

    try:
        for idx, raw_event in enumerate(events[:max_events], 1):
            is_valid, reason = validate_streaming_event(raw_event)
            if not is_valid:
                rejected_count += 1
                continue

            event_payload = enrich_with_replay_metadata(raw_event, sequence_num=idx)

            # 1. Emit to Kafka if available
            if kafka_producer and kafka_available:
                try:
                    kafka_producer.send(kafka_topic, event_payload)
                except Exception as e:
                    pass

            # 2. Append to local streaming sink file
            with open(ACTIVE_STREAM_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(event_payload) + "\n")

            emitted_count += 1

            # Update producer status
            status_data = {
                "status": "STREAMING",
                "kafka_connected": kafka_available,
                "emitted_events": emitted_count,
                "rejected_events": rejected_count,
                "replay_rate_hz": replay_rate_hz,
                "latest_event_city": event_payload.get("City"),
                "latest_event_timestamp": event_payload.get("event_timestamp"),
                "latest_aqi": event_payload.get("AQI"),
                "last_heartbeat": datetime.utcnow().isoformat() + "Z"
            }
            with open(STATUS_FILE, "w", encoding="utf-8") as sf:
                json.dump(status_data, sf, indent=2)

            if emitted_count % 10 == 0 or emitted_count == 1:
                print(f" [REPLAY #{emitted_count:>3}] City: {event_payload.get('City'):<12} | "
                      f"AQI: {str(event_payload.get('AQI')):>5} | "
                      f"Original Datetime: {event_payload.get('event_timestamp')}")

            time.sleep(delay_between_events)

    except KeyboardInterrupt:
        print("\n [INTERRUPTED] Streaming halted by user.")

    elapsed = round(time.time() - start_time, 2)
    print("\n" + "=" * 65)
    print(f" [COMPLETED] Stream replay finished in {elapsed}s.")
    print(f" Total Emitted: {emitted_count} events | Rejected: {rejected_count}")
    print(f" Sink destination: {ACTIVE_STREAM_FILE.relative_to(PROJECT_ROOT)}")
    print("=" * 65)

    # Final status update
    final_status = {
        "status": "IDLE",
        "kafka_connected": kafka_available,
        "emitted_events": emitted_count,
        "rejected_events": rejected_count,
        "replay_rate_hz": replay_rate_hz,
        "duration_seconds": elapsed,
        "completed_at": datetime.utcnow().isoformat() + "Z"
    }
    with open(STATUS_FILE, "w", encoding="utf-8") as sf:
        json.dump(final_status, sf, indent=2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GeoPulse Streaming Replay Producer")
    parser.add_argument("--rate", type=float, default=5.0, help="Replay rate in Hertz (events per second)")
    parser.add_argument("--limit", type=int, default=50, help="Maximum events to replay")
    parser.add_argument("--city", type=str, default=None, help="Optional filter by city name")
    args = parser.parse_args()

    run_producer(replay_rate_hz=args.rate, max_events=args.limit, city_filter=args.city)
