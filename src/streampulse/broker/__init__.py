"""Broker backends for StreamPulse.

get_broker() is the single entry point the rest of the codebase should use;
it keeps the local simulator and the optional Kafka backend interchangeable
behind the same MessageBroker interface.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from streampulse.broker.base import BrokerError, MessageBroker
from streampulse.broker.simulator import LocalBroker

__all__ = ["BrokerError", "MessageBroker", "LocalBroker", "get_broker"]


def get_broker(backend: str = "simulator", **kwargs: Any) -> MessageBroker:
    """Factory for MessageBroker implementations.

    backend="simulator" (default): a local, file-backed broker requiring no
        external infrastructure. Accepts log_dir (default: config default).
    backend="kafka": a thin wrapper around kafka-python. Accepts
        bootstrap_servers. Requires kafka-python to be installed and a
        reachable Kafka cluster; see broker/kafka_broker.py for the
        verification status of this backend in this build environment.
    """
    if backend == "simulator":
        from streampulse import config

        log_dir = kwargs.get("log_dir", config.BROKER_LOG_DIR)
        return LocalBroker(Path(log_dir))
    if backend == "kafka":
        from streampulse.broker.kafka_broker import KafkaBroker

        return KafkaBroker(bootstrap_servers=kwargs.get("bootstrap_servers", "localhost:9092"))
    raise ValueError(f"unknown broker backend: {backend!r}")
