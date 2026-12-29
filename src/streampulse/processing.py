"""Time-window aggregation of retail events, with event-time / watermark
handling for late-arriving events.

This operates on event-time (the event's own `timestamp` field), not
processing time, and keeps windows open in memory for the lifetime of the
aggregator instance so a late event can still be folded into the correct
window as long as that window hasn't already been evicted. A production
system processing unbounded streams would additionally evict/flush windows
once the watermark passes them by some retention horizon; StreamPulse
flushes to SQLite per event instead (see flush()), so windows never grow
unbounded in memory across a long-running consumer process in practice.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from streampulse import persistence

ALL_PRODUCTS_KEY = "__ALL__"


def _parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


@dataclass
class _WindowBucket:
    window_end: datetime
    event_count: int = 0
    total_sales: float = 0.0


class WindowAggregator:
    def __init__(self, window_seconds: int = 60, allowed_lateness_seconds: int = 30):
        self.window_size = timedelta(seconds=window_seconds)
        self.allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
        self._watermark: datetime | None = None
        # windows[(window_start_iso, product_key)] = _WindowBucket
        self._windows: dict[tuple[str, str], _WindowBucket] = {}
        self.late_events_handled = 0

    def _window_start(self, ts: datetime) -> datetime:
        epoch_seconds = ts.timestamp()
        window_seconds = self.window_size.total_seconds()
        bucket_start = (epoch_seconds // window_seconds) * window_seconds
        return datetime.fromtimestamp(bucket_start, tz=UTC)

    def add_event(self, event: dict[str, Any]) -> bool:
        """Fold a normalized event into its window.

        Returns True if the event arrived "late" (its event-time trails the
        current watermark by more than the allowed-lateness grace period).
        Late events are still aggregated (see module docstring) but flagged
        so reporting can surface how much late data arrived.
        """
        ts = _parse_ts(event["timestamp"])
        is_late = self._watermark is not None and ts < self._watermark - self.allowed_lateness

        if self._watermark is None or ts > self._watermark:
            self._watermark = ts

        if is_late:
            self.late_events_handled += 1

        window_start = self._window_start(ts)
        window_end = window_start + self.window_size
        value = event.get("transaction_value") or 0.0
        product_id = event.get("product_id") or ALL_PRODUCTS_KEY

        for key_product in {ALL_PRODUCTS_KEY, product_id}:
            key = (window_start.isoformat(), key_product)
            bucket = self._windows.get(key)
            if bucket is None:
                bucket = _WindowBucket(window_end=window_end)
                self._windows[key] = bucket
            bucket.event_count += 1
            bucket.total_sales += float(value)

        return is_late

    def flush(self, conn: sqlite3.Connection) -> int:
        """Persist (additively) every window-bucket delta accumulated since
        the last flush, then clear in-memory state.

        Returns the number of window rows written. Additive persistence
        makes this safe to call repeatedly, including across consumer
        restarts: each flush only ever adds the deltas seen since the
        previous one.
        """
        count = 0
        for (window_start_iso, product_key), bucket in self._windows.items():
            persistence.upsert_window_aggregate(
                conn,
                window_start=window_start_iso,
                window_end=bucket.window_end.isoformat(),
                product_id=product_key,
                event_count=bucket.event_count,
                total_sales=bucket.total_sales,
            )
            count += 1
        self._windows.clear()
        return count
