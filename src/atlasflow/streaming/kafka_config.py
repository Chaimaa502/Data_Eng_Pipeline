"""Kafka settings shared by Debezium, Flink and local tooling.

The local SQLite demo does not require a broker; these settings describe the
real streaming deployment and are used by the CLI to render Flink templates.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

TOPIC_PREFIX = os.environ.get("ATLASFLOW_KAFKA_PREFIX", "atlasflow")
SOURCE_TABLES: tuple[str, ...] = (
    "customers",
    "orders",
    "shipments",
    "inventory",
    "carriers",
    "tracking_events",
    "disruptions",
)


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str = os.environ.get(
        "ATLASFLOW_KAFKA_BOOTSTRAP", "localhost:9092"
    )
    prefix: str = TOPIC_PREFIX
    partitions: int = int(os.environ.get("ATLASFLOW_PARTITIONS", "3"))
    replication_factor: int = int(
        os.environ.get("ATLASFLOW_KAFKA_REPLICATION", "1")
    )
    consumer_group: str = os.environ.get(
        "ATLASFLOW_KAFKA_GROUP", "atlasflow-flink"
    )
    source_tables: tuple[str, ...] = field(default=SOURCE_TABLES)

    @property
    def cdc_topic_pattern(self) -> str:
        return f"{self.prefix}.public\\..*"

    @property
    def bronze_topic(self) -> str:
        return f"{self.prefix}.bronze.cdc_events"

    def topic_for(self, table: str) -> str:
        return f"{self.prefix}.public.{table}"

    def producer_config(self) -> dict[str, str]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": "true",
            "compression.type": "snappy",
        }

    def consumer_config(self) -> dict[str, str]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": "false",
        }

    def as_dict(self) -> dict[str, object]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "prefix": self.prefix,
            "partitions": self.partitions,
            "replication_factor": self.replication_factor,
            "consumer_group": self.consumer_group,
            "cdc_topic_pattern": self.cdc_topic_pattern,
            "topics": [self.topic_for(table) for table in self.source_tables],
        }


def settings() -> KafkaSettings:
    return KafkaSettings()
