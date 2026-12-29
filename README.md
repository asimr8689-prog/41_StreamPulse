# StreamPulse — Real-Time Retail Event Streaming Pipeline

StreamPulse is a real-time retail event streaming system: a producer
generates synthetic order/payment events, a consumer validates, cleans,
deduplicates and aggregates them in time windows, and everything is
persisted to SQLite with full dead-letter and restart-safety handling.

It is built around Kafka-style concepts (an append-only per-topic log,
consumer-group offsets, at-least-once delivery) but ships with a **local
broker simulator** instead of a live Kafka cluster, because no
Docker/Kafka infrastructure was available in the build environment. The
simulator is swappable for a real Kafka backend — see
[Kafka / Docker status](#kafka--docker-status) below for exactly what was
and wasn't verified.

## Architecture

```
EventProducer --publish--> MessageBroker (LocalBroker: append-only log +
                              per-consumer-group committed offsets)
                                    |
                                  poll()
                                    v
                            StreamConsumer
                    validate -> dedup -> normalize -> aggregate -> persist
                                    |
                                    v
                              SQLite (db/streampulse.db)
                  processed_events | rejected_events | window_aggregates | run_log
```

- **`broker/base.py`** — the `MessageBroker` interface (`publish`, `poll`,
  `commit`, `committed_offset`, `topic_size`).
- **`broker/simulator.py`** — `LocalBroker`: a file-backed, single-partition
  implementation. Each topic is an append-only JSONL log; each consumer
  group's committed offset is stored in its own small file, written with a
  write-temp-then-atomic-replace pattern so a crash mid-commit can't corrupt
  it.
- **`broker/kafka_broker.py`** — a real-Kafka implementation against the
  same interface, using `kafka-python`. Swap it in via
  `get_broker("kafka", bootstrap_servers=...)`. **Not exercised against a
  live broker in this build** (see below).
- **`events.py`** — the event schema (`order_created`, `payment_completed`,
  `order_cancelled`), `validate_event()`, and `normalize_event()`.
- **`producer.py`** — `EventProducer`: seeded/reproducible synthetic event
  generation, with optional injected malformed and duplicate events so the
  consumer's error handling has real cases to exercise.
- **`processing.py`** — `WindowAggregator`: event-time tumbling-window
  aggregation (overall + per-product), with watermark-based late-event
  detection.
- **`consumer.py`** — `StreamConsumer`: polls the broker, validates,
  deduplicates (by `event_id`), normalizes, aggregates, retries transient
  failures, dead-letters events that keep failing, and only commits the
  broker offset after a batch is durably persisted.
- **`persistence.py`** — the SQLite schema and all read/write helpers.
- **`cli.py`** — `produce` / `consume` / `stats` / `report` subcommands.

## Restart & reliability design

Three mechanisms work together so the pipeline never silently loses or
double-counts data:

1. **At-least-once delivery.** The broker only advances a consumer group's
   committed offset *after* the consumer finishes a batch — so a crash
   before that commit causes re-delivery, not data loss.
2. **Idempotent persistence.** Every event's `event_id` is the primary key
   of `processed_events` (`INSERT OR IGNORE`). Re-delivered events are
   recognized as duplicates and skipped, so at-least-once delivery becomes
   effectively-once *processing*.
3. **Per-event transactional aggregation.** A processed event's row and its
   window-aggregate deltas are written in the same SQLite transaction,
   before that event's offset can be committed. Aggregates use an additive
   `UPSERT` (`event_count = event_count + excluded.event_count`), so
   re-running a flush (e.g. after a restart) is always safe.

This is covered by a dedicated test
(`tests/test_consumer.py::test_crash_before_offset_commit_reprocesses_safely_without_double_counting`)
that kills the broker's `commit()` mid-batch and verifies the next run
re-polls the batch, recognizes every event as a duplicate, and leaves
`processed_events` and `window_aggregates` completely unchanged.

## Dead-letter handling

- **Malformed/invalid events** (missing fields, bad types, unparseable
  timestamps, non-positive quantities, unknown `event_type`) fail
  `validate_event()` and go straight to `rejected_events` with
  `stage='validation'` — they never reach processing.
- **Events that keep failing during processing** (simulated in tests via an
  injectable `failure_hook`) are retried up to `max_retries` times, then
  written to `rejected_events` with `stage='dead_letter'` and the final
  error message. Nothing is silently dropped — every rejected or
  dead-lettered event is in the database with its reason.

## Late-arriving events

`WindowAggregator` tracks a watermark (the latest event-time seen). An
event arriving more than `allowed_lateness_seconds` behind the watermark is
flagged `is_late` but is **still aggregated** into its correct window
(windows aren't evicted during a consumer run) — see
`tests/test_processing.py` for the exact semantics. `processed_events.is_late`
and the `late_events` figure in `stats`/`report` surface how much late data
arrived.

## Kafka / Docker status

No Docker daemon and no package-install network access were available in
this build environment (`kafka-python` could not be installed, and no
Kafka broker could be started). Per the project's own instructions, the
local simulator was built instead, and **only the simulator backend has
been tested and run**:

- `broker/kafka_broker.py` exists, is wired into `get_broker("kafka", ...)`,
  and was written against `kafka-python`'s documented API, but **real Kafka
  integration remains unverified** — it has never been run against a live
  broker.
- Everything else in this README (ruff, pytest, the end-to-end run) was
  executed for real, against the local simulator backend.

## Installation

```bash
pip install -r requirements.txt
```

(`kafka-python` is commented out in `requirements.txt` — it's only needed
if you switch to the Kafka backend.)

## Usage

```bash
# Generate 5,000 synthetic events (4% malformed, 3% duplicates) onto the
# "retail-events" topic
python -m streampulse.cli produce --count 5000 --seed 42 \
    --malformed-rate 0.04 --duplicate-rate 0.03

# Drain and process everything currently on the topic
python -m streampulse.cli consume

# Print processing statistics and top products
python -m streampulse.cli stats --top 10

# Write a Markdown execution report to reports/execution_report.md
python -m streampulse.cli report
```

Run `python -m streampulse.cli <command> --help` for the full set of flags
(topic, consumer group, batch size, window size, allowed lateness, retry
count, broker log dir, db path, etc).

## Testing

```bash
ruff check .
pytest -q
```

**Both were actually executed in the build environment — not just
written:**

- `ruff check .` → **all checks passed, 0 issues.**
- `pytest -q` → **49/49 tests passed**, covering: event validation and
  normalization; the broker simulator (publish/poll/commit, independent
  consumer-group offsets, restart-after-commit, malformed broker-log
  lines); the producer (seeded reproducibility, malformed/duplicate
  injection); window aggregation (same/different windows, late events,
  additive flush, overall + per-product buckets); persistence (dedup,
  rejection recording, additive aggregate upserts, summary queries); the
  consumer end to end (valid/malformed/duplicate handling, dead-lettering
  after repeated failures, restart-after-commit, **crash-before-commit
  without double counting**); and a full CLI produce → consume → stats →
  report pipeline, including an idempotent rerun check.

A full real pipeline run (not just the test suite) was also executed:
6,000 events generated (seed 42) and consumed, then a second incremental
batch of 1,200 events (seed 777) produced and consumed, then a third
`consume` run with no new events to verify idempotency. Results:

- **6,740 processed**, **259 rejected** (malformed/invalid), **201
  duplicates detected and skipped**, **0 dead-lettered** (no injected
  processing failures in this demo run — dead-lettering itself is
  exercised directly in `test_consumer.py`).
- Total sales (processed events, excluding cancellations): **$2,899,011.70**.
- The idempotent rerun polled 0 new messages and changed none of the
  totals above, confirming restart safety end to end, not just in tests.
- Output artifacts of this run are included in the project:
  `data/broker_log/` (the event log + committed offsets),
  `db/streampulse.db` (all processed/rejected events and aggregates),
  `reports/execution_report.md` (the generated report), `logs/streampulse.log`
  (structured run logs), and `samples/` (a small excerpt of raw events and
  rejected-event reasons for quick inspection without opening the database).

## Project structure

```
41_StreamPulse/
├── src/streampulse/
│   ├── broker/
│   │   ├── base.py          # MessageBroker interface
│   │   ├── simulator.py     # LocalBroker (tested, default backend)
│   │   └── kafka_broker.py  # KafkaBroker (untested, optional)
│   ├── config.py
│   ├── events.py            # schema + validation + normalization
│   ├── producer.py
│   ├── processing.py        # WindowAggregator
│   ├── consumer.py
│   ├── persistence.py       # SQLite layer
│   └── cli.py
├── tests/                   # 49 pytest tests
├── data/broker_log/         # real run output: topic log + offsets
├── db/streampulse.db        # real run output: SQLite database
├── reports/execution_report.md
├── logs/streampulse.log
├── samples/                 # small excerpts for quick inspection
├── requirements.txt
├── pyproject.toml           # pytest + ruff config
└── .gitignore
```

## Known limitations

- The broker simulator is single-partition per topic — it demonstrates
  consumer-group offset semantics but not partition-level parallelism.
- Real Kafka integration (`broker/kafka_broker.py`) is implemented but
  unverified against a live cluster (see above).
- Window eviction is tied to the consumer process's lifetime (windows are
  flushed to SQLite per event, not evicted from memory on a timer) — fine
  for this project's scale, but a production deployment processing an
  unbounded stream over days would want explicit watermark-based eviction.
