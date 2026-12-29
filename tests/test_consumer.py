import sqlite3

import pytest

from streampulse import persistence
from streampulse.broker.simulator import LocalBroker
from streampulse.consumer import StreamConsumer
from streampulse.producer import EventProducer


def make_consumer(tmp_path, **kwargs):
    broker = LocalBroker(tmp_path / "broker")
    conn = sqlite3.connect(":memory:")
    persistence.init_db(conn)
    consumer = StreamConsumer(broker, conn, **kwargs)
    return broker, conn, consumer


def test_valid_events_are_processed(tmp_path):
    broker, conn, consumer = make_consumer(tmp_path)
    producer = EventProducer(seed=1)
    producer.publish_batch(broker, consumer.topic, count=20)
    stats = consumer.drain()
    assert stats.processed == 20
    assert stats.rejected == 0


def test_malformed_events_are_rejected_not_processed(tmp_path):
    broker, conn, consumer = make_consumer(tmp_path)
    producer = EventProducer(seed=1)
    producer.publish_batch(broker, consumer.topic, count=50, inject_malformed_rate=0.4)
    stats = consumer.drain()
    assert stats.rejected > 0
    assert stats.processed + stats.rejected == 50
    rejected_rows = conn.execute(
        "SELECT COUNT(*) FROM rejected_events WHERE stage = 'validation'"
    ).fetchone()[0]
    assert rejected_rows == stats.rejected


def test_duplicate_events_are_counted_not_double_processed(tmp_path):
    broker, conn, consumer = make_consumer(tmp_path)
    producer = EventProducer(seed=5)
    producer.publish_batch(broker, consumer.topic, count=100, inject_duplicate_rate=0.3)
    stats = consumer.drain()
    assert stats.duplicates > 0
    processed_rows = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
    assert processed_rows == stats.processed


def test_repeatedly_failing_event_is_dead_lettered(tmp_path):
    state = {}

    def failing_hook(event):
        state.setdefault("id", event["event_id"])
        if event["event_id"] == state["id"]:
            raise RuntimeError("simulated downstream failure")

    broker, conn, consumer = make_consumer(tmp_path, max_retries=2, failure_hook=failing_hook)
    producer = EventProducer(seed=1)
    producer.publish_batch(broker, consumer.topic, count=1)
    stats = consumer.drain()
    assert stats.dead_lettered == 1
    assert stats.retried == 2
    assert stats.processed == 0
    row = conn.execute(
        "SELECT stage FROM rejected_events WHERE event_id = ?", (state["id"],)
    ).fetchone()
    assert row == ("dead_letter",)


def test_consumer_restart_after_offset_commit_does_not_reprocess(tmp_path):
    broker, conn, consumer = make_consumer(tmp_path)
    producer = EventProducer(seed=2)
    producer.publish_batch(broker, consumer.topic, count=30)
    consumer.drain()
    assert consumer.stats.processed == 30

    # simulate a restart: fresh consumer instance, same broker + same db
    consumer2 = StreamConsumer(broker, conn, topic=consumer.topic, group=consumer.group)
    stats2 = consumer2.drain()
    assert stats2.processed == 0
    assert stats2.messages_polled == 0  # offsets already committed, nothing left to poll


def test_crash_before_offset_commit_reprocesses_safely_without_double_counting(tmp_path):
    broker, conn, consumer = make_consumer(tmp_path)
    producer = EventProducer(seed=3)
    producer.publish_batch(broker, consumer.topic, count=10)

    original_commit = broker.commit
    calls = {"n": 0}

    def flaky_commit(topic, group, offset):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("simulated crash before offset commit")
        return original_commit(topic, group, offset)

    broker.commit = flaky_commit
    with pytest.raises(RuntimeError):
        consumer.run_once(max_messages=100)

    # every event was already durably persisted even though the offset
    # commit itself failed afterwards
    processed_rows = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
    assert processed_rows == 10
    agg_total_before = conn.execute(
        "SELECT SUM(event_count) FROM window_aggregates WHERE product_id = '__ALL__'"
    ).fetchone()[0]
    assert agg_total_before == 10

    # restart: the offset was never committed, so the same batch is re-polled,
    # but every event is recognized as a duplicate -- nothing is reprocessed
    # or double-counted
    broker.commit = original_commit
    consumer.stats = type(consumer.stats)()
    consumer.run_once(max_messages=100)
    assert consumer.stats.duplicates == 10
    assert consumer.stats.processed == 0

    processed_rows_after = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
    assert processed_rows_after == 10

    agg_total_after = conn.execute(
        "SELECT SUM(event_count) FROM window_aggregates WHERE product_id = '__ALL__'"
    ).fetchone()[0]
    assert agg_total_after == 10  # unchanged -- no double counting
