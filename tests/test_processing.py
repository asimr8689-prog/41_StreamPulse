import sqlite3
from datetime import UTC, datetime, timedelta

from streampulse import persistence
from streampulse.processing import ALL_PRODUCTS_KEY, WindowAggregator


def make_event(ts, product_id="PROD-1", value=10.0):
    return {
        "event_id": f"e-{ts}-{product_id}-{value}",
        "timestamp": ts,
        "product_id": product_id,
        "transaction_value": value,
    }


def make_conn():
    conn = sqlite3.connect(":memory:")
    persistence.init_db(conn)
    return conn


def test_events_in_same_window_are_aggregated_together():
    agg = WindowAggregator(window_seconds=60)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    agg.add_event(make_event(base.isoformat(), value=10))
    agg.add_event(make_event((base + timedelta(seconds=30)).isoformat(), value=15))
    conn = make_conn()
    agg.flush(conn)
    row = conn.execute(
        "SELECT event_count, total_sales FROM window_aggregates WHERE product_id = ?",
        ("PROD-1",),
    ).fetchone()
    assert row == (2, 25.0)


def test_events_in_different_windows_are_separated():
    agg = WindowAggregator(window_seconds=60)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    agg.add_event(make_event(base.isoformat(), value=10))
    agg.add_event(make_event((base + timedelta(minutes=5)).isoformat(), value=20))
    conn = make_conn()
    agg.flush(conn)
    rows = conn.execute(
        "SELECT window_start, event_count FROM window_aggregates WHERE product_id = ?",
        ("PROD-1",),
    ).fetchall()
    assert len(rows) == 2


def test_late_event_is_flagged_and_still_aggregated():
    agg = WindowAggregator(window_seconds=60, allowed_lateness_seconds=30)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    agg.add_event(make_event(base.isoformat()))
    is_late = agg.add_event(make_event((base - timedelta(seconds=120)).isoformat()))
    assert is_late is True
    assert agg.late_events_handled == 1
    conn = make_conn()
    count = agg.flush(conn)
    assert count > 0  # the late event's window was still persisted


def test_on_time_event_within_lateness_window_is_not_flagged():
    agg = WindowAggregator(window_seconds=60, allowed_lateness_seconds=30)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    agg.add_event(make_event(base.isoformat()))
    is_late = agg.add_event(make_event((base - timedelta(seconds=10)).isoformat()))
    assert is_late is False
    assert agg.late_events_handled == 0


def test_flush_is_additive_across_calls():
    agg = WindowAggregator(window_seconds=60)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    conn = make_conn()
    agg.add_event(make_event(base.isoformat(), value=10))
    agg.flush(conn)
    agg.add_event(make_event(base.isoformat(), value=5))
    agg.flush(conn)
    row = conn.execute(
        "SELECT event_count, total_sales FROM window_aggregates WHERE product_id = ?",
        ("PROD-1",),
    ).fetchone()
    assert row == (2, 15.0)


def test_flush_clears_in_memory_windows():
    agg = WindowAggregator(window_seconds=60)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    conn = make_conn()
    agg.add_event(make_event(base.isoformat()))
    assert len(agg._windows) > 0
    agg.flush(conn)
    assert len(agg._windows) == 0


def test_overall_bucket_tracks_all_products():
    agg = WindowAggregator(window_seconds=60)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    agg.add_event(make_event(base.isoformat(), product_id="PROD-1", value=10))
    agg.add_event(make_event(base.isoformat(), product_id="PROD-2", value=20))
    conn = make_conn()
    agg.flush(conn)
    row = conn.execute(
        "SELECT event_count, total_sales FROM window_aggregates WHERE product_id = ?",
        (ALL_PRODUCTS_KEY,),
    ).fetchone()
    assert row == (2, 30.0)
