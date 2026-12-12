"""Check lifecycle demo publication without contacting Kafka."""

import json
import sys
from datetime import datetime
from unittest.mock import Mock

import pytest

import seed_lifecycle
import seed


def test_publishes_repeatable_fixture_to_demo_topic(monkeypatch: pytest.MonkeyPatch):
    """Repeated runs send the same source event to the configured demo topic."""
    kafka = Mock()
    send = Mock(return_value=(0, 3))
    monkeypatch.setattr(seed_lifecycle, "MODE", "demo")
    monkeypatch.setattr(seed_lifecycle, "LIFECYCLE_TOPIC", "wikipedia.lifecycle.demo")
    monkeypatch.setattr(seed_lifecycle, "kafka_producer", lambda: kafka)
    monkeypatch.setattr(seed_lifecycle, "publish", send)
    monkeypatch.setattr(sys, "argv", ["seed_lifecycle.py"])

    seed_lifecycle.main()
    seed_lifecycle.main()

    assert send.call_count == 2
    assert send.call_args_list[0] == send.call_args_list[1]
    args = send.call_args.args
    assert args[:3] == (kafka, "wikipedia.lifecycle.demo", "enwiki:log:900001")
    payload = json.loads(args[3])
    assert payload["meta"]["id"] == "demo-lifecycle-move-1"
    assert int(datetime.fromisoformat(payload["meta"]["dt"]).timestamp()) == payload["timestamp"]


def test_recovery_fixture_has_a_distinct_identity(monkeypatch: pytest.MonkeyPatch):
    send = Mock(return_value=(0, 4))
    monkeypatch.setattr(seed_lifecycle, "MODE", "demo")
    monkeypatch.setattr(seed_lifecycle, "kafka_producer", Mock())
    monkeypatch.setattr(seed_lifecycle, "publish", send)
    monkeypatch.setattr(sys, "argv", ["seed_lifecycle.py", "recovery"])
    seed_lifecycle.main()
    assert send.call_args.args[2] == "enwiki:log:900002"
    assert json.loads(send.call_args.args[3])["meta"]["id"] == "demo-lifecycle-recovery-1"


def test_live_mode_does_not_create_producer(monkeypatch: pytest.MonkeyPatch):
    """Never publish the fixture when the configured mode is live."""
    producer = Mock()
    monkeypatch.setattr(seed_lifecycle, "MODE", "live")
    monkeypatch.setattr(seed_lifecycle, "kafka_producer", producer)

    with pytest.raises(SystemExit, match="LAB_MODE=demo"):
        seed_lifecycle.main()
    producer.assert_not_called()


def test_existing_demo_seed_passes_explicit_topic(
    monkeypatch: pytest.MonkeyPatch, tmp_path
):
    """The existing edit fixtures use the current four-argument publisher."""
    kafka = Mock()
    send = Mock(return_value=(0, 3))
    monkeypatch.setattr(seed, "MODE", "demo")
    monkeypatch.setattr(seed, "ROOT", tmp_path)
    monkeypatch.setattr(seed, "TOPIC", "wikipedia.recentchange.demo")
    monkeypatch.setattr(seed, "kafka_producer", lambda: kafka)
    monkeypatch.setattr(seed, "publish", send)
    monkeypatch.setattr(sys, "argv", ["seed.py", "first"])

    seed.main()

    assert send.call_count == 2
    assert all(call.args[1] == "wikipedia.recentchange.demo" for call in send.call_args_list)
    assert all(len(call.args) == 4 for call in send.call_args_list)
