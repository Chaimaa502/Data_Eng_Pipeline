"""Small Kafka admin/consumer helper used by the streaming verification CLI.

Kept dependency-light: the Docker images install ``kafka-python`` (pure Python),
so the same code works on the host and inside Compose.
"""
from __future__ import annotations

import json
from typing import Any

from .kafka_config import SOURCE_TABLES, settings


def _admin(bootstrap: str | None = None):
    from kafka import KafkaAdminClient

    return KafkaAdminClient(
        bootstrap_servers=bootstrap or settings().bootstrap_servers,
        client_id="atlasflow-admin",
        request_timeout_ms=10000,
    )


def list_topics(bootstrap: str | None = None) -> list[str]:
    admin = _admin(bootstrap)
    try:
        return sorted(admin.list_topics())
    finally:
        admin.close()


def expected_topics() -> list[str]:
    prefix = settings().prefix
    return [f"{prefix}.public.{table}" for table in SOURCE_TABLES]


def topic_offsets(
    bootstrap: str | None = None,
    topics: list[str] | None = None,
) -> dict[str, int]:
    """Return the sum of end offsets for each topic."""
    from kafka import KafkaConsumer, TopicPartition

    bootstrap = bootstrap or settings().bootstrap_servers
    topics = topics or expected_topics()
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        enable_auto_commit=False,
        consumer_timeout_ms=3000,
    )
    try:
        partitions = []
        for topic in topics:
            for partition in consumer.partitions_for_topic(topic) or []:
                partitions.append(TopicPartition(topic, partition))
        if not partitions:
            return {topic: 0 for topic in topics}
        end = consumer.end_offsets(partitions)
        result: dict[str, int] = {topic: 0 for topic in topics}
        for topic_partition, offset in end.items():
            result[topic_partition.topic] += int(offset)
        return result
    finally:
        consumer.close()


def sample_messages(
    topic: str,
    limit: int = 1,
    bootstrap: str | None = None,
    timeout_ms: int = 5000,
) -> list[dict[str, Any]]:
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap or settings().bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda raw: raw.decode("utf-8", errors="replace"),
    )
    messages: list[dict[str, Any]] = []
    try:
        for record in consumer:
            messages.append(
                {
                    "topic": record.topic,
                    "partition": record.partition,
                    "offset": record.offset,
                    "key": record.key.decode("utf-8") if record.key else None,
                    "value": record.value,
                }
            )
            if len(messages) >= limit:
                break
    finally:
        consumer.close()
    return messages


def verify(bootstrap: str | None = None) -> dict[str, Any]:
    topics = list_topics(bootstrap)
    expected = expected_topics()
    offsets = topic_offsets(bootstrap, expected)
    return {
        "topics": topics,
        "expected_topics": expected,
        "missing_topics": [topic for topic in expected if topic not in topics],
        "end_offsets": offsets,
        "total_events": sum(offsets.values()),
    }


if __name__ == "__main__":
    print(json.dumps(verify(), indent=2))
