"""SQLite persistence layer for StreamPulse: the processed-event dedup
ledger, rejected/dead-letter events, window aggregates, and per-run stats.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from streampulse.events import utc_now_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    product_id TEXT,
    order_id TEXT,
    quantity INTEGER,
    unit_price REAL,
    transaction_value REAL,
    event_timestamp TEXT NOT NULL,
    processed_at TEXT NOT NULL,
    is_late INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS rejected_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT,
    raw_payload TEXT NOT NULL,
    reason TEXT NOT NULL,
    stage TEXT NOT NULL,
    rejected_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS window_aggregates (
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    product_id TEXT NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 0,
    total_sales REAL NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (window_start, product_id)
);

CREATE TABLE IF NOT EXISTS run_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    topic TEXT,
    consumer_group TEXT,
    messages_polled INTEGER NOT NULL DEFAULT 0,
    processed_count INTEGER NOT NULL DEFAULT 0,
    duplicate_count INTEGER NOT NULL DEFAULT 0,
    rejected_count INTEGER NOT NULL DEFAULT 0,
    dead_letter_count INTEGER NOT NULL DEFAULT 0
);
"""


def get_connection(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.commit()


def is_duplicate(conn: sqlite3.Connection, event_id: str) -> bool:
    cur = conn.execute("SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,))
    return cur.fetchone() is not None


def insert_processed_event(
    conn: sqlite3.Connection, event: dict[str, Any], is_late: bool = False
) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO processed_events
            (event_id, event_type, customer_id, product_id, order_id,
             quantity, unit_price, transaction_value, event_timestamp,
             processed_at, is_late)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            event["event_id"],
            event["event_type"],
            event["customer_id"],
            event.get("product_id"),
            event.get("order_id"),
            event.get("quantity"),
            event.get("unit_price"),
            event.get("transaction_value"),
            event["timestamp"],
            utc_now_iso(),
            1 if is_late else 0,
        ),
    )


def insert_rejected_event(
    conn: sqlite3.Connection,
    event_id: str | None,
    raw_payload: str,
    reason: str,
    stage: str,
) -> None:
    conn.execute(
        """
        INSERT INTO rejected_events (event_id, raw_payload, reason, stage, rejected_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (event_id, raw_payload, reason, stage, utc_now_iso()),
    )
    conn.commit()


def upsert_window_aggregate(
    conn: sqlite3.Connection,
    window_start: str,
    window_end: str,
    product_id: str,
    event_count: int,
    total_sales: float,
) -> None:
    """Additively merge a window's event_count/total_sales delta.

    Additive (rather than replace) semantics are what make this safe to call
    repeatedly across consumer restarts: each call only ever adds the delta
    produced by the events processed since the previous flush.
    """
    conn.execute(
        """
        INSERT INTO window_aggregates
            (window_start, window_end, product_id, event_count, total_sales, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(window_start, product_id) DO UPDATE SET
            event_count = event_count + excluded.event_count,
            total_sales = total_sales + excluded.total_sales,
            window_end = excluded.window_end,
            updated_at = excluded.updated_at
        """,
        (window_start, window_end, product_id, event_count, total_sales, utc_now_iso()),
    )


def start_run(
    conn: sqlite3.Connection, kind: str, topic: str | None = None, group: str | None = None
) -> int:
    cur = conn.execute(
        "INSERT INTO run_log (kind, started_at, topic, consumer_group) VALUES (?, ?, ?, ?)",
        (kind, utc_now_iso(), topic, group),
    )
    conn.commit()
    return cur.lastrowid


def finish_run(conn: sqlite3.Connection, run_id: int, stats: dict[str, int]) -> None:
    conn.execute(
        """
        UPDATE run_log SET ended_at = ?, messages_polled = ?, processed_count = ?,
            duplicate_count = ?, rejected_count = ?, dead_letter_count = ?
        WHERE id = ?
        """,
        (
            utc_now_iso(),
            stats.get("messages_polled", 0),
            stats.get("processed", 0),
            stats.get("duplicates", 0),
            stats.get("rejected", 0),
            stats.get("dead_lettered", 0),
            run_id,
        ),
    )
    conn.commit()


def get_summary(conn: sqlite3.Connection) -> dict[str, Any]:
    processed = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
    rejected = conn.execute(
        "SELECT COUNT(*) FROM rejected_events WHERE stage = 'validation'"
    ).fetchone()[0]
    dead_lettered = conn.execute(
        "SELECT COUNT(*) FROM rejected_events WHERE stage = 'dead_letter'"
    ).fetchone()[0]
    total_sales = conn.execute(
        "SELECT COALESCE(SUM(transaction_value), 0) FROM processed_events "
        "WHERE event_type != 'order_cancelled'"
    ).fetchone()[0]
    late_events = conn.execute(
        "SELECT COUNT(*) FROM processed_events WHERE is_late = 1"
    ).fetchone()[0]
    runs = conn.execute("SELECT COUNT(*) FROM run_log").fetchone()[0]
    return {
        "processed_events": processed,
        "rejected_events": rejected,
        "dead_lettered_events": dead_lettered,
        "late_events": late_events,
        "total_sales": round(total_sales, 2),
        "runs_recorded": runs,
    }


def get_top_products(conn: sqlite3.Connection, limit: int = 10) -> list[tuple[str, int, float]]:
    cur = conn.execute(
        """
        SELECT product_id, SUM(event_count), SUM(total_sales)
        FROM window_aggregates
        WHERE product_id != '__ALL__'
        GROUP BY product_id
        ORDER BY SUM(total_sales) DESC
        LIMIT ?
        """,
        (limit,),
    )
    return cur.fetchall()
