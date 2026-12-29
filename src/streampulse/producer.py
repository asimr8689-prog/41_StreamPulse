"""Synthetic retail-event producer.

Generates reproducible (seeded) order_created / payment_completed /
order_cancelled events and publishes them to a MessageBroker topic. Can
optionally inject malformed and duplicate events so the consumer's
validation, dead-lettering and dedup logic have something real to exercise.
"""
from __future__ import annotations

import random
import time
import zlib
from datetime import UTC, datetime, timedelta
from typing import Any

from streampulse.broker.base import MessageBroker
from streampulse.events import new_event_id

PRODUCT_CATALOG = [f"PROD-{i:04d}" for i in range(1, 51)]
CUSTOMER_POOL = [f"CUST-{i:05d}" for i in range(1, 501)]

# Deterministic per-product prices. zlib.crc32 (not builtin hash(), which is
# randomized per-process via PYTHONHASHSEED) keeps this reproducible across
# runs and processes.
UNIT_PRICES = {
    product: round(random.Random(zlib.crc32(product.encode())).uniform(5, 250), 2)
    for product in PRODUCT_CATALOG
}

MUTATIONS = ("drop_field", "bad_timestamp", "negative_quantity", "bad_type")


class EventProducer:
    """Deterministic given the same seed: two EventProducer(seed=N) instances
    produce byte-for-byte identical events (aside from each event's randomly
    generated UUID event_id)."""

    def __init__(self, seed: int = 42, start_time: datetime | None = None):
        self.rng = random.Random(seed)
        self.start_time = start_time or datetime(2026, 1, 1, tzinfo=UTC)
        self._elapsed = timedelta()
        self._order_counter = 0

    def _next_timestamp(self) -> datetime:
        self._elapsed += timedelta(seconds=self.rng.uniform(0.1, 3.0))
        return self.start_time + self._elapsed

    def _new_order_id(self) -> str:
        self._order_counter += 1
        return f"ORD-{self._order_counter:08d}"

    def generate_event(
        self, event_type: str | None = None, order_id: str | None = None
    ) -> dict[str, Any]:
        event_type = event_type or self.rng.choices(
            ["order_created", "payment_completed", "order_cancelled"], weights=[0.6, 0.3, 0.1]
        )[0]
        product_id = self.rng.choice(PRODUCT_CATALOG)
        quantity = self.rng.randint(1, 5)
        unit_price = UNIT_PRICES[product_id]
        transaction_value = round(quantity * unit_price, 2)
        return {
            "event_id": new_event_id(),
            "event_type": event_type,
            "timestamp": self._next_timestamp().isoformat(),
            "customer_id": self.rng.choice(CUSTOMER_POOL),
            "product_id": product_id,
            "order_id": order_id or self._new_order_id(),
            "quantity": quantity,
            "unit_price": unit_price,
            "transaction_value": transaction_value,
        }

    def _corrupt(self, event: dict[str, Any]) -> dict[str, Any]:
        corrupted = dict(event)
        mutation = self.rng.choice(MUTATIONS)
        if mutation == "drop_field":
            field_to_drop = self.rng.choice(["customer_id", "event_type", "timestamp"])
            corrupted.pop(field_to_drop, None)
        elif mutation == "bad_timestamp":
            corrupted["timestamp"] = "not-a-timestamp"
        elif mutation == "negative_quantity":
            corrupted["quantity"] = -abs(corrupted.get("quantity") or 1)
        elif mutation == "bad_type":
            corrupted["transaction_value"] = "not-a-number"
        return corrupted

    def generate_batch(
        self,
        count: int,
        inject_malformed_rate: float = 0.0,
        inject_duplicate_rate: float = 0.0,
    ) -> list[dict[str, Any]]:
        batch: list[dict[str, Any]] = []
        last_good: dict[str, Any] | None = None
        for _ in range(count):
            want_duplicate = (
                last_good is not None
                and inject_duplicate_rate
                and self.rng.random() < inject_duplicate_rate
            )
            if want_duplicate:
                batch.append(dict(last_good))
                continue
            event = self.generate_event()
            if inject_malformed_rate and self.rng.random() < inject_malformed_rate:
                event = self._corrupt(event)
            else:
                last_good = event
            batch.append(event)
        return batch

    def publish_batch(
        self,
        broker: MessageBroker,
        topic: str,
        count: int,
        inject_malformed_rate: float = 0.0,
        inject_duplicate_rate: float = 0.0,
    ) -> list[dict[str, Any]]:
        batch = self.generate_batch(count, inject_malformed_rate, inject_duplicate_rate)
        for event in batch:
            broker.publish(topic, event)
        return batch

    def run_continuous(
        self,
        broker: MessageBroker,
        topic: str,
        total_events: int,
        events_per_second: float = 10.0,
        inject_malformed_rate: float = 0.0,
        inject_duplicate_rate: float = 0.0,
        sleep_fn: Any = time.sleep,
    ) -> int:
        """Publish events one at a time at roughly events_per_second, until
        total_events have been sent. sleep_fn is injectable so tests can run
        this without actually waiting in real time."""
        delay = 1.0 / events_per_second if events_per_second > 0 else 0
        produced = 0
        last_good: dict[str, Any] | None = None
        for _ in range(total_events):
            want_duplicate = (
                last_good is not None
                and inject_duplicate_rate
                and self.rng.random() < inject_duplicate_rate
            )
            if want_duplicate:
                event = dict(last_good)
            else:
                event = self.generate_event()
                if inject_malformed_rate and self.rng.random() < inject_malformed_rate:
                    event = self._corrupt(event)
                else:
                    last_good = event
            broker.publish(topic, event)
            produced += 1
            if delay:
                sleep_fn(delay)
        return produced
