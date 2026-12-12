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


def test_normalize_lifecycle_deduplicates_by_wiki_log_id(
    spark,
    lifecycle_module,
):
    """Deduplicate repeated actions while keeping identical IDs across wikis."""
    def event(wiki, stream_id, log_id, rc_id):
        return {
            "meta": {"id": stream_id, "dt": "2026-12-12T10:00:00Z"},
            "id": rc_id,
            "log_id": log_id,
            "type": "log",
            "log_type": "move",
            "log_action": "move",
            "log_params": {"target": "Current title"},
            "wiki": wiki,
            "namespace": 0,
            "title": "Previous title",
        }

    bronze = spark.createDataFrame(
        [
            {
                "raw_json": json.dumps(source_event),
                "topic": "wikipedia.lifecycle.live",
                "partition": 0,
                "offset": offset,
            }
            for offset, source_event in [
                (20, event("enwiki", "stream-en-later", 1001, 601)),
                (19, event("enwiki", "stream-en-earlier", 1001, 602)),
                (21, event("nlwiki", "stream-nl", 1001, 603)),
            ]
        ]
    )

    rows = lifecycle_module.normalize_lifecycle(bronze).collect()
    rows_by_wiki = {row["wiki"]: row for row in rows}

    assert len(rows) == 2
    assert rows_by_wiki["enwiki"]["source_event_id"] == "stream-en-earlier"
    assert rows_by_wiki["enwiki"]["offset"] == 19
    assert rows_by_wiki["nlwiki"]["source_event_id"] == "stream-nl"
    assert rows_by_wiki["nlwiki"]["log_id"] == 1001


def test_normalize_lifecycle_falls_back_when_stream_event_id_is_missing(
    spark,
    lifecycle_module,
):
    """Use available source IDs, then wiki and log ID, when meta.id is absent."""
    source_events = [
        {
            "meta": {"dt": "2026-12-12T10:00:00Z"},
            "id": 701,
            "log_id": 1101,
            "type": "log",
            "log_type": "delete",
            "log_action": "delete",
            "wiki": "enwiki",
            "title": "Event with recent change ID",
        },
        {
            "meta": {"dt": "2026-12-12T10:00:00Z"},
            "log_id": 1102,
            "type": "log",
            "log_type": "delete",
            "log_action": "delete",
            "wiki": "nlwiki",
            "title": "Event with only log ID",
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
    ids_by_log = {row["log_id"]: row["source_event_id"] for row in rows}

    assert ids_by_log == {
        1101: "rc:enwiki:701",
        1102: "log:nlwiki:1102",
    }


def test_silver_backfill_and_later_batch_are_idempotent(
    spark, lifecycle_module, tmp_path, monkeypatch
):
    """Backfill existing Bronze and keep one Silver row across repeat writes."""
    bronze_path = tmp_path / "bronze"
    silver_path = tmp_path / "silver"
    monkeypatch.setattr(lifecycle_module, "BRONZE_PATH", bronze_path)
    monkeypatch.setattr(lifecycle_module, "SILVER_PATH", silver_path)
    event = {
        "meta": {"id": "stream-backfill-first", "dt": "2026-12-12T10:00:00Z"},
        "id": 601, "log_id": 1001, "type": "log", "log_type": "move",
        "log_action": "move", "wiki": "enwiki", "title": "Previous title",
    }
    payload = json.dumps(event)
    def batch(offset):
        return spark.createDataFrame([{
            "raw_json": payload, "topic": "wikipedia.lifecycle.demo",
            "partition": 0, "offset": offset,
        }])

    batch(19).write.format("delta").save(str(bronze_path))
    lifecycle_module.backfill_silver(spark)
    lifecycle_module.backfill_silver(spark)
    later_delivery = {
        **event,
        "meta": {"id": "stream-backfill-redelivery", "dt": "2026-12-12T10:00:00Z"},
    }
    redelivery = spark.createDataFrame([{
        "raw_json": json.dumps(later_delivery),
        "topic": "wikipedia.lifecycle.demo",
        "partition": 0,
        "offset": 20,
    }])
    lifecycle_module.write_silver(
        spark, lifecycle_module.normalize_lifecycle(redelivery)
    )

    rows = spark.read.format("delta").load(str(silver_path)).collect()
    assert len(rows) == 1
    assert rows[0]["source_event_id"] == "stream-backfill-first"
    assert rows[0]["offset"] == 19


def test_retry_after_silver_failure_does_not_duplicate_bronze(
    spark, lifecycle_module, tmp_path, monkeypatch
):
    """Retry the same batch after a Silver failure and check both tables."""
    bronze_path = tmp_path / "bronze"
    silver_path = tmp_path / "silver"
    progress_path = tmp_path / "progress.json"
    monkeypatch.setattr(lifecycle_module, "BRONZE_PATH", bronze_path)
    monkeypatch.setattr(lifecycle_module, "SILVER_PATH", silver_path)
    monkeypatch.setattr(lifecycle_module, "PROGRESS_PATH", progress_path)
    event = {
        "meta": {"id": "stream-retry", "dt": "2026-12-12T10:00:00Z"},
        "id": 601, "log_id": 1001, "type": "log", "log_type": "move",
        "log_action": "move", "wiki": "enwiki", "title": "Previous title",
    }
    batch = spark.createDataFrame([{
        "raw_json": json.dumps(event), "topic": "wikipedia.lifecycle.demo",
        "partition": 0, "offset": 4,
    }])
    original_write = lifecycle_module.write_silver
    def fail_write(_spark, _events):
        raise RuntimeError("Injected Silver failure")

    monkeypatch.setattr(lifecycle_module, "write_silver", fail_write)
    with pytest.raises(RuntimeError, match="Injected Silver failure"):
        lifecycle_module.write_bronze_batch(batch, 0)
    assert not progress_path.exists()

    monkeypatch.setattr(lifecycle_module, "write_silver", original_write)
    lifecycle_module.write_bronze_batch(batch, 0)
    assert spark.read.format("delta").load(str(bronze_path)).count() == 1
    assert spark.read.format("delta").load(str(silver_path)).count() == 1
    progress = json.loads(progress_path.read_text(encoding="utf-8"))
    assert progress["next_offsets"][lifecycle_module.LIFECYCLE_TOPIC]["0"] == 5


def test_stream_requires_backfill_when_progress_exists_but_silver_is_missing(
    lifecycle_module, tmp_path, monkeypatch
):
    """Prevent a Bronze-only checkpoint from silently skipping old Silver rows."""
    from unittest.mock import Mock
    import sys

    progress = tmp_path / "progress.json"
    progress.write_text("{}", encoding="utf-8")
    spark = Mock()
    monkeypatch.setattr(lifecycle_module, "LIFECYCLE_ROOT", tmp_path)
    monkeypatch.setattr(lifecycle_module, "PROGRESS_PATH", progress)
    monkeypatch.setattr(lifecycle_module, "SILVER_PATH", tmp_path / "silver")
    monkeypatch.setattr(lifecycle_module, "spark_session", lambda **kwargs: spark)
    monkeypatch.setattr(lifecycle_module.DeltaTable, "isDeltaTable", lambda *_: False)
    monkeypatch.setattr(sys, "argv", ["lifecycle_process.py", "--once"])

    with pytest.raises(RuntimeError, match="--backfill-silver"):
        lifecycle_module.main()
    spark.stop.assert_called_once()


def test_failure_switch_is_rejected_in_live_mode(lifecycle_module, monkeypatch):
    """The failure injection must never start a live Spark session."""
    import sys
    from unittest.mock import Mock

    start_spark = Mock()
    monkeypatch.setattr(lifecycle_module, "MODE", "live")
    monkeypatch.setattr(lifecycle_module, "spark_session", start_spark)
    monkeypatch.setenv("LIFECYCLE_FAIL_AFTER_BRONZE", "1")
    monkeypatch.setattr(sys, "argv", ["lifecycle_process.py", "--once"])

    with pytest.raises(SystemExit) as error:
        lifecycle_module.main()
    assert error.value.code == 2
    start_spark.assert_not_called()

