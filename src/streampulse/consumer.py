"""Streaming consumer: polls the broker, validates, dedups, transforms,
aggregates and persists retail events, with retries and dead-lettering.

Restart-safety design: for every event, the processed_events insert and the
window_aggregates upsert happen in the same (uncommitted) SQLite
transaction, which is committed immediately after. Only once that commit
has succeeded do we advance to the next event; only once an entire polled
batch has been committed to SQLite do we commit the broker offset for that
batch. If the process crashes or the offset commit itself fails, the next
run re-polls the same batch, but every already-processed event is
recognized via its event_id in processed_events and skipped as a duplicate
-- so restart causes re-delivery, never silent data loss or double-counted
aggregates.
"""
from __future__ import annotations

import json
import logging
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from streampulse import persistence
from streampulse.broker.base import MessageBroker
from streampulse.events import normalize_event, validate_event
from streampulse.processing import WindowAggregator

logger = logging.getLogger(__name__)


@dataclass
class ConsumerStats:
    messages_polled: int = 0
    processed: int = 0
    duplicates: int = 0
    rejected: int = 0
    dead_lettered: int = 0
    retried: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "messages_polled": self.messages_polled,
            "processed": self.processed,
            "duplicates": self.duplicates,
            "rejected": self.rejected,
            "dead_lettered": self.dead_lettered,
            "retried": self.retried,
        }


class StreamConsumer:
    def __init__(
        self,
        broker: MessageBroker,
        conn: sqlite3.Connection,
        topic: str = "retail-events",
        group: str = "stream-processor",
        max_retries: int = 3,
        window_seconds: int = 60,
        allowed_lateness_seconds: int = 30,
        failure_hook: Callable[[dict[str, Any]], None] | None = None,
    ):
        self.broker = broker
        self.conn = conn
        self.topic = topic
        self.group = group
        self.max_retries = max_retries
        self.aggregator = WindowAggregator(
            window_seconds=window_seconds, allowed_lateness_seconds=allowed_lateness_seconds
        )
        # Lets tests (and, in principle, chaos-style checks) simulate a
        # transient downstream failure for a specific event without
        # touching production code paths.
        self._failure_hook = failure_hook
        self.stats = ConsumerStats()

    def _process_one(self, raw: dict[str, Any]) -> None:
        """Validate, dedup, transform, aggregate and persist a single raw
        event. Raises if a transient failure should trigger a retry."""
        if "__malformed_raw__" in raw:
            persistence.insert_rejected_event(
                self.conn, None, json.dumps(raw), "malformed JSON on the broker log", "validation"
            )
            self.stats.rejected += 1
            return

        errors = validate_event(raw)
        if errors:
            persistence.insert_rejected_event(
                self.conn,
                raw.get("event_id"),
                json.dumps(raw, default=str),
                "; ".join(errors),
                "validation",
            )
            self.stats.rejected += 1
            return

        event_id = raw["event_id"]
        if persistence.is_duplicate(self.conn, event_id):
            self.stats.duplicates += 1
            return

        normalized = normalize_event(raw)

        if self._failure_hook is not None:
            self._failure_hook(normalized)  # may raise to simulate a transient failure

        is_late = self.aggregator.add_event(normalized)
        persistence.insert_processed_event(self.conn, normalized, is_late=is_late)
        # Flush this event's window deltas in the same (uncommitted)
        # transaction as the processed-event insert -- see module docstring.
        self.aggregator.flush(self.conn)
        self.stats.processed += 1

    def _process_with_retries(self, raw: dict[str, Any]) -> None:
        attempt = 0
        while True:
            try:
                self._process_one(raw)
                return
            except Exception as exc:  # noqa: BLE001 - broad on purpose: dead-letter anything
                attempt += 1
                if attempt > self.max_retries:
                    persistence.insert_rejected_event(
                        self.conn,
                        raw.get("event_id"),
                        json.dumps(raw, default=str),
                        f"processing failed after {self.max_retries} retries: {exc}",
                        "dead_letter",
                    )
                    self.stats.dead_lettered += 1
                    return
                self.stats.retried += 1
                logger.warning(
                    "retrying event %s after error (attempt %s/%s): %s",
                    raw.get("event_id"),
                    attempt,
                    self.max_retries,
                    exc,
                )
                time.sleep(0)  # a real deployment could add exponential backoff here

    def run_once(self, max_messages: int = 100) -> ConsumerStats:
        """Poll and process a single batch; commit the broker offset only
        after every event in the batch has been durably persisted."""
        batch = self.broker.poll(self.topic, self.group, max_messages=max_messages)
        self.stats.messages_polled += len(batch)
        if not batch:
            return self.stats

        last_offset = self.broker.committed_offset(self.topic, self.group)
        for offset, raw in batch:
            self._process_with_retries(raw)
            self.conn.commit()
            last_offset = offset
        self.broker.commit(self.topic, self.group, last_offset)
        return self.stats

    def drain(self, max_messages_per_poll: int = 100, max_batches: int = 1000) -> ConsumerStats:
        """Repeatedly poll until the topic is caught up (or max_batches is hit)."""
        batches = 0
        while batches < max_batches:
            before = self.stats.messages_polled
            self.run_once(max_messages=max_messages_per_poll)
            batches += 1
            if self.stats.messages_polled == before:
                break
        return self.stats
