"""Kafka-backed implementation of MessageBroker, using kafka-python.

This module is imported lazily by get_broker("kafka", ...) so the rest of
StreamPulse has no hard dependency on kafka-python or a running broker.

IMPORTANT / VERIFICATION STATUS: this class was written against
kafka-python's documented public API but has NOT been exercised against a
live Kafka cluster in this build environment — no Docker/Kafka
infrastructure and no package-install network access were available here.
Treat it as reference-quality, not verified, until it has actually been run
against a real broker. The local simulator (broker/simulator.py) is the
backend that was actually tested, and is what the default CLI and test
suite use.
"""
from __future__ import annotations

import json
from typing import Any

from streampulse.broker.base import BrokerError, MessageBroker

try:
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.errors import KafkaError
except ImportError:  # pragma: no cover - exercised only when kafka-python is absent
    KafkaConsumer = None
    KafkaProducer = None
    TopicPartition = None
    KafkaError = Exception


class KafkaBroker(MessageBroker):
    def __init__(self, bootstrap_servers: str = "localhost:9092"):
        if KafkaProducer is None:
            raise BrokerError(
                "kafka-python is not installed. Install it with "
                "`pip install kafka-python` and ensure a Kafka broker is "
                "reachable before using this backend."
            )
        self.bootstrap_servers = bootstrap_servers
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        )
        self._consumers: dict[tuple[str, str], Any] = {}

    def _get_consumer(self, topic: str, group: str):
        key = (topic, group)
        if key not in self._consumers:
            self._consumers[key] = KafkaConsumer(
                topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=group,
                enable_auto_commit=False,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
            )
        return self._consumers[key]

    def publish(self, topic: str, event: dict[str, Any]) -> int:
        try:
            future = self._producer.send(topic, value=event)
            record_metadata = future.get(timeout=10)
            return record_metadata.offset
        except KafkaError as exc:
            raise BrokerError(f"failed to publish to kafka topic {topic}: {exc}") from exc

    def poll(
        self, topic: str, group: str, max_messages: int = 100
    ) -> list[tuple[int, dict[str, Any]]]:
        consumer = self._get_consumer(topic, group)
        records = consumer.poll(timeout_ms=1000, max_records=max_messages)
        results: list[tuple[int, dict[str, Any]]] = []
        for record_list in records.values():
            for record in record_list:
                results.append((record.offset, record.value))
        return results

    def commit(self, topic: str, group: str, offset: int) -> None:
        consumer = self._get_consumer(topic, group)
        consumer.commit({TopicPartition(topic, 0): offset + 1})

    def committed_offset(self, topic: str, group: str) -> int:
        consumer = self._get_consumer(topic, group)
        committed = consumer.committed(TopicPartition(topic, 0))
        return (committed - 1) if committed is not None else -1

    def topic_size(self, topic: str) -> int:
        consumer = self._get_consumer(topic, group="__size_probe__")
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        consumer.seek_to_end(tp)
        return consumer.position(tp)
