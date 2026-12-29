"""Command-line interface for StreamPulse: produce, consume, stats, report."""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path

from streampulse import config, persistence
from streampulse.broker import get_broker
from streampulse.consumer import StreamConsumer
from streampulse.producer import EventProducer

_logging_configured = False


def _setup_logging() -> None:
    global _logging_configured
    if _logging_configured:
        return
    config.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format=config.LOG_FORMAT,
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(config.LOGS_DIR / "streampulse.log"),
        ],
    )
    _logging_configured = True


logger = logging.getLogger(__name__)


def cmd_produce(args: argparse.Namespace) -> None:
    logger.info(
        "produce starting: topic=%s count=%s seed=%s malformed_rate=%s duplicate_rate=%s",
        args.topic,
        args.count,
        args.seed,
        args.malformed_rate,
        args.duplicate_rate,
    )
    broker = get_broker("simulator", log_dir=args.log_dir)
    producer = EventProducer(seed=args.seed)
    batch = producer.publish_batch(
        broker,
        topic=args.topic,
        count=args.count,
        inject_malformed_rate=args.malformed_rate,
        inject_duplicate_rate=args.duplicate_rate,
    )
    logger.info("produce finished: published=%s topic=%s", len(batch), args.topic)
    print(f"Published {len(batch)} events to topic '{args.topic}' (log dir: {args.log_dir})")


def cmd_consume(args: argparse.Namespace) -> None:
    logger.info(
        "consume starting: topic=%s group=%s batch_size=%s window_seconds=%s",
        args.topic,
        args.group,
        args.batch_size,
        args.window_seconds,
    )
    broker = get_broker("simulator", log_dir=args.log_dir)
    conn = persistence.get_connection(args.db)
    persistence.init_db(conn)
    consumer = StreamConsumer(
        broker,
        conn,
        topic=args.topic,
        group=args.group,
        max_retries=args.max_retries,
        window_seconds=args.window_seconds,
        allowed_lateness_seconds=args.allowed_lateness,
    )
    run_id = persistence.start_run(conn, "consume", args.topic, args.group)
    consumer.drain(max_messages_per_poll=args.batch_size, max_batches=args.max_batches)
    persistence.finish_run(conn, run_id, consumer.stats.as_dict())
    logger.info("consume finished: run_id=%s stats=%s", run_id, consumer.stats.as_dict())
    print(f"Consumer stats: {consumer.stats.as_dict()}")
    conn.close()


def cmd_stats(args: argparse.Namespace) -> None:
    conn = persistence.get_connection(args.db)
    persistence.init_db(conn)
    summary = persistence.get_summary(conn)
    print("StreamPulse processing statistics")
    for key, value in summary.items():
        print(f"  {key}: {value}")
    print("Top products by sales:")
    for product_id, count, sales in persistence.get_top_products(conn, limit=args.top):
        print(f"  {product_id}: {count} events, ${sales:,.2f}")
    conn.close()


def cmd_report(args: argparse.Namespace) -> None:
    conn = persistence.get_connection(args.db)
    persistence.init_db(conn)
    summary = persistence.get_summary(conn)
    top_products = persistence.get_top_products(conn, limit=args.top)
    reports_dir = Path(args.reports_dir)
    reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = reports_dir / args.out
    lines = [
        "# StreamPulse Execution Report",
        "",
        f"Generated: {datetime.now(UTC).isoformat()}",
        "",
        "## Summary",
        "",
        f"- Processed events: {summary['processed_events']}",
        f"- Rejected (validation) events: {summary['rejected_events']}",
        f"- Dead-lettered events: {summary['dead_lettered_events']}",
        f"- Late-arriving events handled: {summary['late_events']}",
        f"- Total sales (processed, excluding cancellations): ${summary['total_sales']:,.2f}",
        f"- Runs recorded: {summary['runs_recorded']}",
        "",
        "## Top products by sales",
        "",
        "| Product | Events | Sales |",
        "|---|---|---|",
    ]
    for product_id, count, sales in top_products:
        lines.append(f"| {product_id} | {count} | ${sales:,.2f} |")
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Report written to {report_path}")
    conn.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="streampulse", description="StreamPulse retail event streaming pipeline"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_produce = sub.add_parser("produce", help="generate and publish synthetic events")
    p_produce.add_argument("--topic", default=config.DEFAULT_TOPIC)
    p_produce.add_argument("--log-dir", default=str(config.BROKER_LOG_DIR))
    p_produce.add_argument("--count", type=int, default=500)
    p_produce.add_argument("--seed", type=int, default=42)
    p_produce.add_argument("--malformed-rate", type=float, default=0.03)
    p_produce.add_argument("--duplicate-rate", type=float, default=0.02)
    p_produce.set_defaults(func=cmd_produce)

    p_consume = sub.add_parser("consume", help="drain and process events from a topic")
    p_consume.add_argument("--topic", default=config.DEFAULT_TOPIC)
    p_consume.add_argument("--group", default=config.DEFAULT_GROUP)
    p_consume.add_argument("--log-dir", default=str(config.BROKER_LOG_DIR))
    p_consume.add_argument("--db", default=str(config.DB_PATH))
    p_consume.add_argument("--batch-size", type=int, default=100)
    p_consume.add_argument("--max-batches", type=int, default=1000)
    p_consume.add_argument("--max-retries", type=int, default=config.DEFAULT_MAX_RETRIES)
    p_consume.add_argument("--window-seconds", type=int, default=config.DEFAULT_WINDOW_SECONDS)
    p_consume.add_argument(
        "--allowed-lateness", type=int, default=config.DEFAULT_ALLOWED_LATENESS_SECONDS
    )
    p_consume.set_defaults(func=cmd_consume)

    p_stats = sub.add_parser("stats", help="show processing statistics")
    p_stats.add_argument("--db", default=str(config.DB_PATH))
    p_stats.add_argument("--top", type=int, default=5)
    p_stats.set_defaults(func=cmd_stats)

    p_report = sub.add_parser("report", help="generate a markdown execution report")
    p_report.add_argument("--db", default=str(config.DB_PATH))
    p_report.add_argument("--top", type=int, default=10)
    p_report.add_argument("--out", default="execution_report.md")
    p_report.add_argument("--reports-dir", default=str(config.REPORTS_DIR))
    p_report.set_defaults(func=cmd_report)

    return parser


def main(argv: list[str] | None = None) -> int:
    _setup_logging()
    parser = build_parser()
    args = parser.parse_args(argv)
    args.func(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
