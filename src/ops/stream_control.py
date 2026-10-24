"""
Start/stop the GeoPulse streaming pipeline (used by the dashboard and scripts).

  python -m src.ops.stream_control start-consumer [--reset] [--no-hbase]
  python -m src.ops.stream_control start-producer [--city Delhi] [--start 2020-06-01] [--end 2020-06-07]
                                                  [--interval 0.2] [--inject-malformed 50]
  python -m src.ops.stream_control stop-producer | stop-consumer | status
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.ops import jobs

CONSUMER_SCRIPT = "src/streaming/spark_streaming_consumer.py"


def start_consumer(reset: bool = False, hbase: bool = True) -> dict:
    """Start the consumer. reset=True clears sinks/checkpoints AND recreates the topic for a clean replay."""
    from src.streaming.kafka_admin import ensure_topic, recreate_topic

    if jobs.container_state("geopulse-spark") != "running":
        raise RuntimeError("Spark container is not running - start it with: docker compose --profile spark up -d")
    if reset:
        if jobs.is_running("producer"):
            raise RuntimeError("stop the producer before a full reset")
        recreate_topic()
    else:
        ensure_topic()  # raises if Kafka is unreachable
    args = [a for a, on in (("--hbase", hbase), ("--reset", reset)) if on]
    return jobs.start_process("consumer", jobs.spark_submit_cmd(CONSUMER_SCRIPT, *args))


def stop_consumer() -> str:
    return jobs.stop_process("consumer", grace_seconds=40, container_pattern="spark_streaming_consumer.py")


def start_producer(city: str | None = None, start: str = "2020-06-01", end: str = "2020-06-07",
                   interval: float = 0.2, inject_malformed: int = 0, limit: int = 0) -> dict:
    args = ["--start", start, "--end", end, "--interval", str(interval)]
    if city:
        args += ["--city", city]
    if inject_malformed:
        args += ["--inject-malformed", str(inject_malformed)]
    if limit:
        args += ["--limit", str(limit)]
    return jobs.start_process("producer", jobs.python_cmd("src.streaming.kafka_producer", *args))


def stop_producer() -> str:
    return jobs.stop_process("producer", grace_seconds=10)


def status() -> dict:
    return {name: {"running": jobs.is_running(name), "runtime": jobs.read_runtime(name)}
            for name in ("producer", "consumer")}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("start-consumer")
    c.add_argument("--reset", action="store_true")
    c.add_argument("--no-hbase", action="store_true")
    pr = sub.add_parser("start-producer")
    pr.add_argument("--city")
    pr.add_argument("--start", default="2020-06-01")
    pr.add_argument("--end", default="2020-06-07")
    pr.add_argument("--interval", type=float, default=config.REPLAY_INTERVAL_SECONDS)
    pr.add_argument("--inject-malformed", type=int, default=0)
    pr.add_argument("--limit", type=int, default=0)
    for name in ("stop-producer", "stop-consumer", "status"):
        sub.add_parser(name)
    a = p.parse_args(argv)
    if a.cmd == "start-consumer":
        out = start_consumer(reset=a.reset, hbase=not a.no_hbase)
    elif a.cmd == "start-producer":
        out = start_producer(a.city, a.start, a.end, a.interval, a.inject_malformed, a.limit)
    elif a.cmd == "stop-producer":
        out = stop_producer()
    elif a.cmd == "stop-consumer":
        out = stop_consumer()
    else:
        out = status()
    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
