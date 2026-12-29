from streampulse.broker.simulator import LocalBroker
from streampulse.events import validate_event
from streampulse.producer import EventProducer


def _strip_ids(batch):
    return [{k: v for k, v in e.items() if k != "event_id"} for e in batch]


def test_same_seed_produces_identical_events():
    batch1 = EventProducer(seed=7).generate_batch(20)
    batch2 = EventProducer(seed=7).generate_batch(20)
    # event_id is a fresh uuid per call (not seeded) -- compare everything else
    assert _strip_ids(batch1) == _strip_ids(batch2)


def test_different_seeds_produce_different_events():
    batch1 = EventProducer(seed=1).generate_batch(20)
    batch2 = EventProducer(seed=2).generate_batch(20)
    assert _strip_ids(batch1) != _strip_ids(batch2)


def test_generated_events_are_individually_valid():
    batch = EventProducer(seed=1).generate_batch(50)
    for event in batch:
        assert validate_event(event) == []


def test_malformed_injection_produces_some_invalid_events():
    batch = EventProducer(seed=2).generate_batch(200, inject_malformed_rate=0.5)
    invalid = [e for e in batch if validate_event(e)]
    assert len(invalid) > 0


def test_duplicate_injection_repeats_event_ids():
    batch = EventProducer(seed=3).generate_batch(200, inject_duplicate_rate=0.5)
    ids = [e["event_id"] for e in batch]
    assert len(set(ids)) < len(ids)


def test_zero_injection_rates_produce_no_malformed_or_duplicate_events():
    batch = EventProducer(seed=4).generate_batch(100)
    ids = [e["event_id"] for e in batch]
    assert len(set(ids)) == len(ids)
    assert all(validate_event(e) == [] for e in batch)


def test_publish_batch_writes_to_broker(tmp_path):
    broker = LocalBroker(tmp_path)
    producer = EventProducer(seed=9)
    batch = producer.publish_batch(broker, "retail-events", count=10)
    assert broker.topic_size("retail-events") == 10
    assert len(batch) == 10


def test_run_continuous_publishes_requested_count(tmp_path):
    broker = LocalBroker(tmp_path)
    producer = EventProducer(seed=11)
    calls = []
    produced = producer.run_continuous(
        broker,
        "retail-events",
        total_events=15,
        events_per_second=1000,
        sleep_fn=calls.append,
    )
    assert produced == 15
    assert broker.topic_size("retail-events") == 15
    assert len(calls) == 15
