import sqlite3

from streampulse import persistence


def make_conn():
    conn = sqlite3.connect(":memory:")
    persistence.init_db(conn)
    return conn


def sample_event(event_id="e1"):
    return {
        "event_id": event_id,
        "event_type": "order_created",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
        "order_id": "ORD-1",
        "quantity": 2,
        "unit_price": 5.0,
        "transaction_value": 10.0,
        "timestamp": "2026-01-01T00:00:00+00:00",
    }


def test_insert_and_dedup_check():
    conn = make_conn()
    assert persistence.is_duplicate(conn, "e1") is False
    persistence.insert_processed_event(conn, sample_event())
    conn.commit()
    assert persistence.is_duplicate(conn, "e1") is True


def test_inserting_same_event_twice_does_not_duplicate_row():
    conn = make_conn()
    persistence.insert_processed_event(conn, sample_event())
    persistence.insert_processed_event(conn, sample_event())  # INSERT OR IGNORE
    conn.commit()
    count = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
    assert count == 1


def test_rejected_event_recorded_with_reason():
    conn = make_conn()
    persistence.insert_rejected_event(conn, "e2", "{}", "missing field", "validation")
    row = conn.execute("SELECT event_id, reason, stage FROM rejected_events").fetchone()
    assert row == ("e2", "missing field", "validation")


def test_window_aggregate_upsert_is_additive():
    conn = make_conn()
    persistence.upsert_window_aggregate(conn, "W1", "W1end", "PROD-1", 2, 20.0)
    persistence.upsert_window_aggregate(conn, "W1", "W1end", "PROD-1", 3, 30.0)
    row = conn.execute(
        "SELECT event_count, total_sales FROM window_aggregates "
        "WHERE window_start = ? AND product_id = ?",
        ("W1", "PROD-1"),
    ).fetchone()
    assert row == (5, 50.0)


def test_window_aggregate_distinguishes_products():
    conn = make_conn()
    persistence.upsert_window_aggregate(conn, "W1", "W1end", "PROD-1", 1, 10.0)
    persistence.upsert_window_aggregate(conn, "W1", "W1end", "PROD-2", 1, 20.0)
    rows = conn.execute(
        "SELECT product_id, total_sales FROM window_aggregates "
        "WHERE window_start = ? ORDER BY product_id",
        ("W1",),
    ).fetchall()
    assert rows == [("PROD-1", 10.0), ("PROD-2", 20.0)]


def test_summary_computes_totals_excluding_cancellations():
    conn = make_conn()
    persistence.insert_processed_event(conn, sample_event("e1"))
    cancelled = sample_event("e2")
    cancelled["event_type"] = "order_cancelled"
    cancelled["transaction_value"] = None
    persistence.insert_processed_event(conn, cancelled)
    conn.commit()
    summary = persistence.get_summary(conn)
    assert summary["processed_events"] == 2
    assert summary["total_sales"] == 10.0


def test_summary_counts_late_events():
    conn = make_conn()
    persistence.insert_processed_event(conn, sample_event("e1"), is_late=True)
    conn.commit()
    summary = persistence.get_summary(conn)
    assert summary["late_events"] == 1


def test_get_top_products_orders_by_sales_descending():
    conn = make_conn()
    persistence.upsert_window_aggregate(conn, "W1", "W1end", "PROD-1", 1, 10.0)
    persistence.upsert_window_aggregate(conn, "W1", "W1end", "PROD-2", 1, 99.0)
    persistence.upsert_window_aggregate(conn, "W1", "W1end", "__ALL__", 2, 109.0)
    top = persistence.get_top_products(conn, limit=10)
    assert top[0][0] == "PROD-2"
    assert all(row[0] != "__ALL__" for row in top)


def test_run_log_lifecycle():
    conn = make_conn()
    run_id = persistence.start_run(conn, "consume", "retail-events", "group1")
    persistence.finish_run(
        conn,
        run_id,
        {"messages_polled": 5, "processed": 4, "duplicates": 1, "rejected": 0, "dead_lettered": 0},
    )
    row = conn.execute(
        "SELECT messages_polled, processed_count FROM run_log WHERE id = ?", (run_id,)
    ).fetchone()
    assert row == (5, 4)
