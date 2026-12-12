"""Test lifecycle event normalization with small local Spark inputs."""

import json
import os
import shutil
from datetime import datetime

import pytest


@pytest.fixture(scope="session")
def lifecycle_module():
    """Load the lifecycle Spark module when its runtime dependencies exist."""
    pytest.importorskip("pyspark", reason="Install the Spark dependency group")
    pytest.importorskip("delta", reason="Install the Spark dependency group")
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        pytest.skip(
            "Spark integration tests require Java; run them in the Dev Container"
        )

    import lifecycle_process

    return lifecycle_process


@pytest.fixture(scope="session")
def spark(lifecycle_module):
    """Start the project's local Spark session without a Kafka connector."""
    session = lifecycle_module.spark_session(with_kafka=False)
    yield session
    session.stop()


def test_normalize_lifecycle_preserves_actions_and_move_target(
    spark,
    lifecycle_module,
):
    """Keep log actions distinct and extract a move target when one exists."""
    event_time = "2026-12-12T10:00:00Z"
    source_events = [
        {
            "meta": {"id": "stream-move-1", "dt": event_time},
            "id": 501,
            "log_id": 901,
            "type": "log",
            "log_type": "move",
            "log_action": "move",
            "log_params": {"target": "New article title", "noredir": "0"},
            "wiki": "enwiki",
            "namespace": 0,
            "title": "Old article title",
        },
        {
            "meta": {"id": "stream-delete-1", "dt": event_time},
            "id": 502,
            "log_id": 902,
            "type": "log",
            "log_type": "delete",
            "log_action": "delete",
            "log_params": [],
            "wiki": "enwiki",
            "namespace": 0,
            "title": "Removed article",
        },
        {
            "meta": {"id": "stream-revision-1", "dt": event_time},
            "id": 503,
            "log_id": 903,
            "type": "log",
            "log_type": "delete",
            "log_action": "revision",
            "log_params": [],
            "wiki": "enwiki",
            "namespace": 0,
            "title": "Revision-hidden article",
        },
        {
            "meta": {"id": "stream-restore-1", "dt": event_time},
            "id": 504,
            "log_id": 904,
            "type": "log",
            "log_type": "delete",
            "log_action": "restore",
            "log_params": [],
            "wiki": "enwiki",
            "namespace": 0,
            "title": "Restored article",
        },
        {
            "meta": {"id": "stream-protect-1", "dt": event_time},
            "id": 505,
            "log_id": 905,
            "type": "log",
            "log_type": "protect",
            "log_action": "modify",
            "log_params": [],
            "wiki": "enwiki",
            "namespace": 0,
            "title": "Protected article",
        },
    ]
    bronze = spark.createDataFrame(
        [
            {
                "raw_json": json.dumps(event),
                "topic": "wikipedia.lifecycle.live",
                "partition": 0,
                "offset": offset,
            }
            for offset, event in enumerate(source_events)
        ]
    )

    rows = lifecycle_module.normalize_lifecycle(bronze).collect()
    rows_by_action = {row["log_action"]: row for row in rows}

    assert len(rows) == len(source_events)
    assert rows_by_action["move"]["source_event_id"] == "stream-move-1"
    assert rows_by_action["move"]["log_id"] == 901
    assert rows_by_action["move"]["event_time"] == datetime(2026, 12, 12, 10)
    assert rows_by_action["move"]["title"] == "Old article title"
    assert rows_by_action["move"]["target_title"] == "New article title"
    assert rows_by_action["move"]["topic"] == "wikipedia.lifecycle.live"
    assert rows_by_action["move"]["partition"] == 0
    assert rows_by_action["move"]["offset"] == 0

    assert rows_by_action["delete"]["target_title"] is None
    assert rows_by_action["revision"]["log_type"] == "delete"
    assert rows_by_action["restore"]["log_type"] == "delete"
    assert rows_by_action["modify"]["log_type"] == "protect"


def test_normalize_lifecycle_deduplicates_by_stream_event_id(
    spark,
    lifecycle_module,
):
    """Keep the lowest Kafka offset when a source event is delivered twice."""
    event = {
        "meta": {"id": "stream-duplicate-1", "dt": "2026-12-12T10:00:00Z"},
        "id": 601,
        "log_id": 1001,
        "type": "log",
        "log_type": "move",
        "log_action": "move",
        "log_params": {"target": "Current title"},
        "wiki": "enwiki",
        "namespace": 0,
        "title": "Previous title",
    }
    payload = json.dumps(event)
    bronze = spark.createDataFrame(
        [
            {
                "raw_json": payload,
                "topic": "wikipedia.lifecycle.live",
                "partition": 0,
                "offset": offset,
            }
            for offset in (20, 19)
        ]
    )

    rows = lifecycle_module.normalize_lifecycle(bronze).collect()

    assert len(rows) == 1
    assert rows[0]["source_event_id"] == "stream-duplicate-1"
    assert rows[0]["offset"] == 19

