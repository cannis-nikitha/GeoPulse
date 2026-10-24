"""Kafka topic administration for GeoPulse (host side, kafka-python)."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config

PARTITIONS = 3


def ensure_topic(topic: str | None = None, bootstrap: str | None = None, partitions: int = PARTITIONS) -> str:
    """Create the replay topic if missing. Returns 'created' or 'exists'. Raises if Kafka is down."""
    from kafka import KafkaAdminClient
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError

    topic = topic or config.KAFKA_TOPIC
    admin = KafkaAdminClient(bootstrap_servers=bootstrap or config.KAFKA_BOOTSTRAP_SERVERS,
                             request_timeout_ms=10000, client_id="geopulse-admin")
    try:
        if topic in admin.list_topics():
            return "exists"
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
        return "created"
    except TopicAlreadyExistsError:
        return "exists"
    finally:
        admin.close()


def recreate_topic(topic: str | None = None, bootstrap: str | None = None, partitions: int = PARTITIONS) -> str:
    """Delete and re-create the replay topic (used by a full streaming reset)."""
    import time

    from kafka import KafkaAdminClient
    from kafka.errors import UnknownTopicOrPartitionError

    topic = topic or config.KAFKA_TOPIC
    admin = KafkaAdminClient(bootstrap_servers=bootstrap or config.KAFKA_BOOTSTRAP_SERVERS,
                             request_timeout_ms=10000, client_id="geopulse-admin")
    try:
        try:
            admin.delete_topics([topic])
        except UnknownTopicOrPartitionError:
            pass
        for _ in range(20):                      # deletion is asynchronous
            if topic not in admin.list_topics():
                break
            time.sleep(0.5)
    finally:
        admin.close()
    return ensure_topic(topic, bootstrap, partitions)


if __name__ == "__main__":
    print(f"topic '{config.KAFKA_TOPIC}': {ensure_topic()}")
