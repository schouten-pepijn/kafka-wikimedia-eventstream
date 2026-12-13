"""Check dashboard filtering and saved pipeline history handling."""

import pandas as pd
import pytest
from confluent_kafka import KafkaException
from types import SimpleNamespace
from unittest.mock import Mock
from deltalake import write_deltalake

import dashboard_data
from dashboard_pages.activity import ActivitySelection, filter_gold
from dashboard_pages.page_explorer import filter_silver
from dashboard_pages.pipeline_health import batch_history_frames
from dashboard_pages import pipeline_health


def test_gold_and_silver_use_same_minute_boundary(monkeypatch):
    now = pd.Timestamp("2026-12-11T12:34:30Z")
    class FixedTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            return now

    monkeypatch.setattr("dashboard_pages.activity.pd.Timestamp", FixedTimestamp)
    gold = pd.DataFrame({"wiki": ["enwiki", "enwiki"], "namespace": [0, 0], "minute_utc": pd.to_datetime(["2026-12-11T11:33:00Z", "2026-12-11T11:34:00Z"])})
    silver = pd.DataFrame({"wiki": ["enwiki", "enwiki"], "namespace": [0, 0], "event_time": pd.to_datetime(["2026-12-11T11:33:59Z", "2026-12-11T11:34:01Z"])})
    selected, cutoff = filter_gold(gold, "Articles", "enwiki", "Last hour")
    choice = ActivitySelection("Articles", "enwiki", "Last hour", cutoff, selected)
    selected_silver = filter_silver(silver, choice)
    assert cutoff == pd.Timestamp("2026-12-11T11:34:00Z")
    assert len(selected) == 1
    assert selected_silver is not None and len(selected_silver) == 1


def test_history_handles_missing_and_invalid_records():
    history, delays = batch_history_frames({"recent_batches": [None, {"batch_id": 2, "recorded_at": "2026-12-11T12:00:00Z", "kafka_offsets": {"0": {"estimated_backlog": 3}}}]})
    assert history["batch_id"].tolist() == [2]
    assert history["estimated_backlog"].tolist() == [3]
    assert delays.empty


def test_missing_dashboard_data_is_reported_as_empty(monkeypatch):
    monkeypatch.setattr("pathlib.Path.is_dir", lambda self: False)
    monkeypatch.setattr(dashboard_data, "read_json", lambda path, default: default)
    dashboard_data.read_gold.clear()
    dashboard_data.read_silver.clear()
    try:
        assert dashboard_data.read_gold().empty
        assert dashboard_data.read_silver().empty
        assert dashboard_data.read_progress() is None
    finally:
        dashboard_data.read_gold.clear()
        dashboard_data.read_silver.clear()


def test_read_silver_selects_dashboard_columns_and_checks_schema(tmp_path, monkeypatch):
    """Extra stored fields are omitted and missing required fields stay visible."""
    monkeypatch.setattr(dashboard_data, "ROOT", tmp_path)
    silver_path = tmp_path / "silver"
    row = {
        "event_id": "event-1",
        "event_time": "2026-12-11T12:00:00Z",
        "wiki": "enwiki",
        "title": "Example",
        "namespace": 0,
        "change_type": "edit",
        "is_bot": False,
        "length_old": 10,
        "length_new": 12,
        "revision_old": 1,
        "revision_new": 2,
        "is_minor": False,
        "size_delta_bytes": 2,
        "partition": 0,
        "offset": 1,
        "topic": "extra",
    }
    write_deltalake(str(silver_path), pd.DataFrame([row]))
    dashboard_data.read_silver.clear()
    try:
        result = dashboard_data.read_silver()
        assert set(result.columns) == dashboard_data.SILVER_COLUMNS
        assert result.iloc[0]["event_id"] == "event-1"
        assert result.iloc[0]["event_time"] == pd.Timestamp("2026-12-11T12:00:00Z")

        write_deltalake(
            str(silver_path),
            pd.DataFrame({"event_id": ["event-2"]}),
            mode="overwrite",
            schema_mode="overwrite",
        )
        dashboard_data.read_silver.clear()
        with pytest.raises(ValueError, match="Silver table is missing columns"):
            dashboard_data.read_silver()
    finally:
        dashboard_data.read_silver.clear()


def test_kafka_offset_counts_supports_lifecycle_and_retention(monkeypatch):
    """Sum retained backlog and expired offsets across lifecycle partitions."""
    topic = "wikipedia.lifecycle.demo"
    consumer = Mock()
    consumer.list_topics.return_value = SimpleNamespace(
        topics={topic: SimpleNamespace(error=None, partitions={0: None, 1: None})}
    )
    consumer.get_watermark_offsets.side_effect = [(10, 20), (0, 7)]
    monkeypatch.setattr(pipeline_health, "Consumer", lambda *_: consumer)
    progress = {"topic": topic, "next_offsets": {topic: {"0": 8, "1": 5}}}

    assert pipeline_health.kafka_offset_counts(
        progress, topic, require_saved_offsets=True
    ) == (12, 2)
    consumer.list_topics.assert_called_once_with(topic, timeout=5)
    consumer.close.assert_called_once()


def test_kafka_offset_counts_preserves_edit_missing_partition_behavior(monkeypatch):
    """The existing edit dashboard assumes a missing offset starts at low."""
    topic = pipeline_health.TOPIC
    consumer = Mock()
    consumer.list_topics.return_value = SimpleNamespace(
        topics={topic: SimpleNamespace(error=None, partitions={0: None})}
    )
    consumer.get_watermark_offsets.return_value = (10, 20)
    monkeypatch.setattr(pipeline_health, "Consumer", lambda *_: consumer)

    assert pipeline_health.kafka_offset_counts({"next_offsets": {topic: {}}}) == (10, 0)
    consumer.close.assert_called_once()


def test_kafka_offset_counts_strict_rejects_missing_partition_and_topic(monkeypatch):
    """Lifecycle estimates are unavailable for missing offsets or the wrong topic."""
    topic = "wikipedia.lifecycle.demo"
    consumer = Mock()
    consumer.list_topics.return_value = SimpleNamespace(
        topics={topic: SimpleNamespace(error=None, partitions={0: None})}
    )
    consumer.get_watermark_offsets.return_value = (10, 20)
    factory = Mock(return_value=consumer)
    monkeypatch.setattr(pipeline_health, "Consumer", factory)

    assert pipeline_health.kafka_offset_counts(
        {"topic": topic, "next_offsets": {topic: {}}},
        topic,
        require_saved_offsets=True,
    ) is None
    consumer.close.assert_called_once()
    factory.reset_mock()
    assert pipeline_health.kafka_offset_counts(
        {"topic": "other", "next_offsets": {topic: {"0": 10}}},
        topic,
        require_saved_offsets=True,
    ) is None
    factory.assert_not_called()


@pytest.mark.parametrize("metadata", [None, "error", "no_partitions"])
def test_lifecycle_offsets_unavailable_for_incomplete_metadata(monkeypatch, metadata):
    """Do not turn missing topic metadata into an apparent zero backlog."""
    topic = "wikipedia.lifecycle.demo"
    consumer = Mock()
    topic_metadata = {
        None: None,
        "error": SimpleNamespace(error="unavailable", partitions={0: None}),
        "no_partitions": SimpleNamespace(error=None, partitions={}),
    }[metadata]
    consumer.list_topics.return_value = SimpleNamespace(topics={topic: topic_metadata})
    monkeypatch.setattr(pipeline_health, "Consumer", lambda *_: consumer)

    result = pipeline_health.kafka_offset_counts(
        {"topic": topic, "next_offsets": {topic: {"0": 1}}},
        topic,
        require_saved_offsets=True,
    )

    assert result is None
    consumer.close.assert_called_once()


def test_lifecycle_offsets_unavailable_when_kafka_fails(monkeypatch):
    """Close the temporary client and return unavailable when Kafka fails."""
    topic = "wikipedia.lifecycle.demo"
    consumer = Mock()
    consumer.list_topics.side_effect = KafkaException("broker unavailable")
    monkeypatch.setattr(pipeline_health, "Consumer", lambda *_: consumer)

    assert pipeline_health.kafka_offset_counts(
        {"topic": topic, "next_offsets": {topic: {"0": 1}}},
        topic,
        require_saved_offsets=True,
    ) is None
    consumer.close.assert_called_once()
