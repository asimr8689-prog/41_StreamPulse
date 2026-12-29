from streampulse.broker.simulator import LocalBroker


def test_publish_and_poll_returns_events_in_order(tmp_path):
    broker = LocalBroker(tmp_path)
    for i in range(5):
        broker.publish("topic1", {"n": i})
    batch = broker.poll("topic1", "group1", max_messages=10)
    assert [event["n"] for _, event in batch] == [0, 1, 2, 3, 4]


def test_poll_respects_max_messages(tmp_path):
    broker = LocalBroker(tmp_path)
    for i in range(10):
        broker.publish("topic1", {"n": i})
    batch = broker.poll("topic1", "group1", max_messages=4)
    assert len(batch) == 4


def test_commit_advances_offset_so_poll_does_not_repeat(tmp_path):
    broker = LocalBroker(tmp_path)
    for i in range(5):
        broker.publish("topic1", {"n": i})
    batch = broker.poll("topic1", "group1", max_messages=3)
    last_offset = batch[-1][0]
    broker.commit("topic1", "group1", last_offset)
    next_batch = broker.poll("topic1", "group1", max_messages=10)
    assert [event["n"] for _, event in next_batch] == [3, 4]


def test_independent_consumer_groups_have_independent_offsets(tmp_path):
    broker = LocalBroker(tmp_path)
    for i in range(3):
        broker.publish("topic1", {"n": i})
    broker.commit("topic1", "group-a", 1)
    group_a_batch = broker.poll("topic1", "group-a", max_messages=10)
    group_b_batch = broker.poll("topic1", "group-b", max_messages=10)
    assert [e["n"] for _, e in group_a_batch] == [2]
    assert [e["n"] for _, e in group_b_batch] == [0, 1, 2]


def test_restart_does_not_lose_or_duplicate_committed_progress(tmp_path):
    broker = LocalBroker(tmp_path)
    for i in range(10):
        broker.publish("topic1", {"n": i})
    batch = broker.poll("topic1", "group1", max_messages=5)
    broker.commit("topic1", "group1", batch[-1][0])

    # a fresh LocalBroker instance pointed at the same log dir simulates a
    # full process restart
    restarted = LocalBroker(tmp_path)
    remaining = restarted.poll("topic1", "group1", max_messages=100)
    assert [e["n"] for _, e in remaining] == [5, 6, 7, 8, 9]


def test_committed_offset_defaults_to_negative_one(tmp_path):
    broker = LocalBroker(tmp_path)
    assert broker.committed_offset("unknown-topic", "group1") == -1


def test_topic_size_tracks_published_count(tmp_path):
    broker = LocalBroker(tmp_path)
    assert broker.topic_size("topic1") == 0
    for i in range(7):
        broker.publish("topic1", {"n": i})
    assert broker.topic_size("topic1") == 7


def test_malformed_json_line_is_surfaced_not_crashed_on(tmp_path):
    broker = LocalBroker(tmp_path)
    broker.publish("topic1", {"n": 1})
    log_path = tmp_path / "topic1.log.jsonl"
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write("{not valid json\n")
    broker.publish("topic1", {"n": 2})
    batch = broker.poll("topic1", "group1", max_messages=10)
    assert batch[1][1].get("__malformed_raw__") is not None
    assert batch[2][1]["n"] == 2
