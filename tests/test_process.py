"""Check Spark data rules with tiny local fixtures instead of live Kafka data.

These tests start local Spark and use temporary Delta paths. They do not read
Wikimedia or the project's live/demo tables, so they can be repeated safely.
"""

import json
import os
import shutil
from datetime import datetime, timezone

import pytest


@pytest.fixture(scope="session")
def process_module():
    """Load process only when this environment can run the Spark tests."""
    # Producer-only host test runs may not have Spark, Delta, or a Java runtime.
    pytest.importorskip("pyspark", reason="Install the Spark dependency group")
    pytest.importorskip("delta", reason="Install the Spark dependency group")
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        pytest.skip(
            "Spark integration tests require Java; run them in the Dev Container"
        )

    import process

    return process


@pytest.fixture(scope="session")
def spark(process_module):
    """Start the project's local Spark session without a Kafka connector."""
    session = process_module.spark_session(with_kafka=False)
    yield session
    session.stop()


def test_normalize_deduplicates_events_and_drops_invalid_json(
    spark,
    process_module,
):
    """Keep the lowest Kafka offset for a duplicate and discard malformed JSON."""
    event = {
        "meta": {
            "id": "demo-a",
            "dt": "2026-12-09T13:00:00Z",
            "domain": "en.wikipedia.org",
        },
        "wiki": "enwiki",
        "title": "Kafka",
        "type": "edit",
        "bot": False,
    }
    payload = json.dumps(event)
    received_at = datetime(2026, 12, 9, 13, 0, 1)

    bronze = spark.createDataFrame(
        [
            {
                "raw_json": payload,
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 10,
            },
            {
                "raw_json": payload,
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 11,
            },
            {
                "raw_json": "{invalid JSON",
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 12,
            },
        ]
    )

    rows = process_module.normalize(bronze).collect()

    assert len(rows) == 1
    assert rows[0]["event_id"] == "demo-a"
    assert rows[0]["offset"] == 10
    assert rows[0]["title"] == "Kafka"


def test_normalize_builds_fallback_id_and_uses_unix_time(spark, process_module):
    """Use RecentChange's numeric fields when metadata ID/time are missing."""
    timestamp = 1_796_678_460
    event = {
        "meta": {"domain": "nl.wikipedia.org"},
        "id": 3004,
        "timestamp": timestamp,
        "wiki": "nlwiki",
        "title": "Streaming",
        "type": "new",
    }
    bronze = spark.createDataFrame(
        [
            {
                "raw_json": json.dumps(event),
                "received_at": datetime(2026, 12, 9, 13, 0, 1),
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 20,
            }
        ]
    )

    rows = process_module.normalize(bronze).collect()

    assert len(rows) == 1
    assert rows[0]["event_id"] == "rc:nlwiki:3004"
    assert rows[0]["event_time"] == datetime.fromtimestamp(
        timestamp,
        tz=timezone.utc,
    ).replace(tzinfo=None)
    assert rows[0]["is_bot"] is False


def test_normalize_filters_unselected_wikis_types_and_canary_events(
    spark,
    process_module,
):
    """Exclude events outside the configured wiki/type filters and canaries."""
    received_at = datetime(2026, 12, 9, 13, 0, 1)
    events = [
        {
            "meta": {"id": "excluded-wiki", "domain": "de.wikipedia.org"},
            "wiki": "dewiki",
            "title": "Other wiki",
            "type": "edit",
        },
        {
            "meta": {"id": "excluded-type", "domain": "en.wikipedia.org"},
            "wiki": "enwiki",
            "title": "Other change type",
            "type": "delete",
        },
        {
            "meta": {"id": "canary", "domain": "canary"},
            "wiki": "enwiki",
            "title": "Canary event",
            "type": "edit",
        },
    ]
    bronze = spark.createDataFrame(
        [
            {
                "raw_json": json.dumps(event),
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": offset,
            }
            for offset, event in enumerate(events)
        ]
    )

    assert process_module.normalize(bronze).count() == 0


def test_aggregate_gold_recounts_the_full_affected_minute(spark, process_module):
    """Refresh one touched group from all Silver rows, including a bot edit."""
    silver = spark.createDataFrame(
        [
            {
                "event_time": datetime(2026, 12, 9, 13, 0, 5),
                "wiki": "enwiki",
                "title": "Kafka",
                "change_type": "edit",
                "is_bot": False,
            },
            {
                "event_time": datetime(2026, 12, 9, 13, 0, 50),
                "wiki": "enwiki",
                "title": "Kafka",
                "change_type": "edit",
                "is_bot": True,
            },
            {
                "event_time": datetime(2026, 12, 9, 13, 1, 10),
                "wiki": "nlwiki",
                "title": "Streaming",
                "change_type": "new",
                "is_bot": False,
            },
        ]
    )
    # This represents the late event that caused the 13:00 Kafka group to refresh.
    affected_events = spark.createDataFrame(
        [
            {
                "event_time": datetime(2026, 12, 9, 13, 0, 50),
                "wiki": "enwiki",
                "title": "Kafka",
                "change_type": "edit",
            }
        ]
    )

    rows = process_module.aggregate_gold(silver, affected_events).collect()

    assert len(rows) == 1
    assert rows[0]["minute_utc"] == datetime(2026, 12, 9, 13, 0)
    assert rows[0]["wiki"] == "enwiki"
    assert rows[0]["title"] == "Kafka"
    assert rows[0]["change_type"] == "edit"
    assert rows[0]["changes"] == 2
    assert rows[0]["bot_changes"] == 1


def test_replay_rebuilds_silver_and_gold_repeatably(
    spark,
    process_module,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
):
    """Rebuild isolated Delta outputs and get the same rows on a second run."""
    monkeypatch.setattr(process_module, "ROOT", tmp_path)
    received_at = datetime(2026, 12, 9, 13, 0, 1)
    first_event = {
        "meta": {
            "id": "demo-a",
            "dt": "2026-12-09T13:00:00Z",
            "domain": "en.wikipedia.org",
        },
        "wiki": "enwiki",
        "title": "Kafka",
        "type": "edit",
        "bot": False,
    }
    second_event = {
        "meta": {
            "id": "demo-b",
            "dt": "2026-12-09T13:00:30Z",
            "domain": "nl.wikipedia.org",
        },
        "wiki": "nlwiki",
        "title": "Streaming",
        "type": "new",
        "bot": True,
    }
    bronze = spark.createDataFrame(
        [
            {
                "raw_json": json.dumps(first_event),
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 10,
            },
            {
                "raw_json": json.dumps(first_event),
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 11,
            },
            {
                "raw_json": "{invalid JSON",
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 12,
            },
            {
                "raw_json": json.dumps(second_event),
                "received_at": received_at,
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": 13,
            },
        ]
    )
    bronze_path = tmp_path / "bronze"
    bronze.write.format("delta").mode("overwrite").save(str(bronze_path))

    silver_path = tmp_path / "replay" / "pytest-replay" / "silver"
    gold_path = tmp_path / "replay" / "pytest-replay" / "gold"

    for _ in range(2):
        process_module.replay_bronze(spark, "pytest-replay")

        silver_rows = spark.read.format("delta").load(str(silver_path)).collect()
        gold_rows = spark.read.format("delta").load(str(gold_path)).collect()

        assert {
            (row["event_id"], row["title"], row["offset"]) for row in silver_rows
        } == {
            ("demo-a", "Kafka", 10),
            ("demo-b", "Streaming", 13),
        }
        assert {
            (
                row["wiki"],
                row["title"],
                row["change_type"],
                row["changes"],
                row["bot_changes"],
            )
            for row in gold_rows
        } == {
            ("enwiki", "Kafka", "edit", 1, 0),
            ("nlwiki", "Streaming", "new", 1, 1),
        }


def test_normalize_activity_preserves_namespaces_and_deduplicates(
    spark,
    process_module,
) -> None:
    """Keep article, talk, and unknown namespaces without counting duplicates."""
    common = {
        "wiki": "enwiki",
        "type": "edit",
        "bot": False,
    }

    article = {
        **common,
        "meta": {
            "id": "article-a",
            "dt": "2026-12-09T13:00:00Z",
        },
        "title": "Kafka",
        "namespace": 0,
    }

    talk = {
        **common,
        "meta": {
            "id": "talk-a",
            "dt": "2026-12-09T13:00:01Z",
        },
        "title": "Talk:Kafka",
        "namespace": 1,
    }

    unknown = {
        **common,
        "meta": {
            "id": "unknown-a",
            "dt": "2026-12-09T13:00:02Z",
        },
        "title": "Missing namespace",
        # Missing namespace must remain unknown, rather than becoming article 0.
    }

    bronze = spark.createDataFrame(
        [
            {
                "raw_json": json.dumps(event),
                "received_at": datetime(2026, 12, 9, 13, 0, 3),
                "topic": "wikipedia.recentchange.demo",
                "partition": 0,
                "offset": offset,
            }
            # The final record repeats the first event at a later offset.
            for offset, event in enumerate([article, talk, unknown, article])
        ]
    )

    result = process_module.normalize_activity(bronze)
    rows = result.collect()

    # Check row count separately so duplicate IDs cannot hide in a dictionary.
    assert len(rows) == 3
    assert result.schema["namespace"].dataType.simpleString() == "int"

    actual = {row["event_id"]: (row["namespace"], row["offset"]) for row in rows}

    assert actual == {
        "article-a": (0, 0),
        "talk-a": (1, 1),
        "unknown-a": (None, 2),
    }


def test_summarize_activity_counts_changes_and_preserves_unknown_namespace(
    spark,
    process_module,
) -> None:
    """Count page activity while keeping wikis and unknown namespaces separate."""
    earlier = datetime(2026, 12, 9, 13, 0, 0)
    later = datetime(2026, 12, 9, 13, 1, 0)

    events = spark.createDataFrame(
        [
            ("enwiki", 0, "Kafka", "new", False, earlier),
            ("enwiki", 0, "Kafka", "edit", True, later),
            ("nlwiki", 0, "Kafka", "edit", False, earlier),
            ("enwiki", None, "Unknown page", "edit", False, earlier),
        ],
        schema=(
            "wiki STRING, namespace INT, title STRING, "
            "change_type STRING, is_bot BOOLEAN, event_time TIMESTAMP"
        ),
    )

    rows = process_module.summarize_activity(events).collect()

    assert len(rows) == 3

    actual = {
        (row["wiki"], row["namespace"], row["title"]): (
            row["changes"],
            row["edits"],
            row["page_creations"],
            row["bot_changes"],
            row["latest_event_time"],
        )
        for row in rows
    }

    assert actual == {
        ("enwiki", 0, "Kafka"): (2, 1, 1, 1, later),
        ("nlwiki", 0, "Kafka"): (1, 1, 0, 0, earlier),
        ("enwiki", None, "Unknown page"): (1, 1, 0, 0, earlier),
    }

    # Grouping must preserve the total number of supplied events.
    assert sum(row["changes"] for row in rows) == 4
