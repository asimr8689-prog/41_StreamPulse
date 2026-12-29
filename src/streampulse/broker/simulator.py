"""A local, file-backed event broker that mimics the parts of Kafka's model
StreamPulse relies on: an append-only per-topic log, and per-consumer-group
committed offsets, so a consumer can be killed and restarted without
reprocessing messages it already committed.

This is NOT Kafka. It has a single partition per topic, does no
replication, and offers no network protocol. It exists so StreamPulse is
runnable and testable without a Kafka cluster or Docker. See
broker/kafka_broker.py for the real-Kafka-backed implementation, which
follows the same MessageBroker interface and can be swapped in via
get_broker("kafka", ...) once real Kafka infrastructure is available.
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
from pathlib import Path
from typing import Any

from streampulse.broker.base import BrokerError, MessageBroker

logger = logging.getLogger(__name__)


class LocalBroker(MessageBroker):
    def __init__(self, log_dir: str | Path):
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def _topic_path(self, topic: str) -> Path:
        return self.log_dir / f"{topic}.log.jsonl"

    def _offsets_path(self, topic: str, group: str) -> Path:
        safe_group = group.replace("/", "_")
        return self.log_dir / f"{topic}__{safe_group}.offset"

    def publish(self, topic: str, event: dict[str, Any]) -> int:
        path = self._topic_path(topic)
        with self._lock:
            try:
                line = json.dumps(event, default=str)
            except (TypeError, ValueError) as exc:
                raise BrokerError(f"event is not JSON-serializable: {exc}") from exc
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            return self.topic_size(topic) - 1

    def poll(
        self, topic: str, group: str, max_messages: int = 100
    ) -> list[tuple[int, dict[str, Any]]]:
        path = self._topic_path(topic)
        if not path.exists():
            return []
        start = self.committed_offset(topic, group) + 1
        results: list[tuple[int, dict[str, Any]]] = []
        with open(path, encoding="utf-8") as fh:
            for offset, line in enumerate(fh):
                if offset < start:
                    continue
                if len(results) >= max_messages:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    event = {"__malformed_raw__": line}
                results.append((offset, event))
        return results

    def commit(self, topic: str, group: str, offset: int) -> None:
        path = self._offsets_path(topic, group)
        with self._lock:
            # Write-to-temp-then-replace: atomic on POSIX and Windows, so a
            # crash mid-write can never leave a corrupt/partial offset file.
            fd, tmp_path = tempfile.mkstemp(dir=self.log_dir)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(str(offset))
            os.replace(tmp_path, path)

    def committed_offset(self, topic: str, group: str) -> int:
        path = self._offsets_path(topic, group)
        if not path.exists():
            return -1
        text = path.read_text(encoding="utf-8").strip()
        return int(text) if text else -1

    def topic_size(self, topic: str) -> int:
        path = self._topic_path(topic)
        if not path.exists():
            return 0
        with open(path, encoding="utf-8") as fh:
            return sum(1 for _ in fh)
