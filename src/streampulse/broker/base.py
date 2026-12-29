"""Abstract broker interface shared by the local simulator and the optional
Kafka backend."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class BrokerError(Exception):
    """Raised for broker-level failures (connection, serialization, etc.)."""


class MessageBroker(ABC):
    """A minimal publish/poll/commit interface modeled on Kafka's
    consumer-group semantics.

    Implementations provide at-least-once delivery: a message is only
    considered "done" once its offset has been committed by the consumer
    that processed it. StreamConsumer pairs this with event_id-based
    deduplication in persistence.py to get effectively-once processing
    without requiring exactly-once delivery from the broker itself.
    """

    @abstractmethod
    def publish(self, topic: str, event: dict[str, Any]) -> int:
        """Append an event to a topic's log. Returns the offset it was written at."""

    @abstractmethod
    def poll(
        self, topic: str, group: str, max_messages: int = 100
    ) -> list[tuple[int, dict[str, Any]]]:
        """Return up to max_messages (offset, event) pairs after the group's
        committed offset, in offset order."""

    @abstractmethod
    def commit(self, topic: str, group: str, offset: int) -> None:
        """Durably record that all messages up to and including offset have
        been processed by this group."""

    @abstractmethod
    def committed_offset(self, topic: str, group: str) -> int:
        """Return the last committed offset for a group (-1 if none committed yet)."""

    @abstractmethod
    def topic_size(self, topic: str) -> int:
        """Return the number of messages currently in a topic's log."""
