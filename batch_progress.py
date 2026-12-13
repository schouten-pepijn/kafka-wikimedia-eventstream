"""Measure edit batch progress and save the dashboard snapshot after a commit."""

import logging
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from pyspark.sql import Column, DataFrame, Row
from pyspark.sql import functions as F

from config import BOOTSTRAP, atomic_json, read_json

LOGGER = logging.getLogger(__name__)

MAX_RECENT_BATCHES = 500
KAFKA_METADATA_TIMEOUT_SECONDS = 2
DELAY_PERCENTILE_ACCURACY = 1_000


def format_utc_timestamp(value: datetime) -> str:
    """Format a datetime as an ISO timestamp ending in ``Z``.

    Spark may return a naive datetime even when its session timezone is UTC.
    This function treats naive values as UTC and converts aware values to UTC.

    Args:
        value: The timestamp to serialize.

    Returns:
        An ISO-8601 string in UTC, for example ``2026-12-09T13:00:00Z``.
    """
    # Spark timestamps can arrive as naive Python datetimes. The Spark session
    # uses UTC, so treat a naive value as UTC before formatting it.
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)

    return value.astimezone(tz=UTC).isoformat().replace("+00:00", "Z")


def sample_kafka_offsets(
    next_offsets: dict[str, dict[str, int]],
    topic: str,
) -> dict[str, dict[str, int]] | None:
    """Sample retained Kafka offsets for the partitions Spark has tracked.

    The returned values distinguish the low watermark (oldest retained offset)
    from the exclusive high watermark (the next offset Kafka would assign).
    Each partition's record includes Spark's next offset, both watermarks, the
    estimated unread retained offsets, and offsets already removed by retention.
    This client only requests metadata; it never subscribes, reads records, or
    commits consumer offsets.

    Returns ``None`` if Kafka metadata cannot be read, so this optional health
    measurement does not prevent a successfully processed batch from advancing.
    """
    stored_topic_offsets = next_offsets.get(topic)
    if stored_topic_offsets is None:
        return None

    consumer: Consumer | None = None
    try:
        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"wiki-process-health-{uuid4()}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
            }
        )
        topic_metadata = consumer.list_topics(
            topic,
            timeout=KAFKA_METADATA_TIMEOUT_SECONDS,
        ).topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            return None

        samples: dict[str, dict[str, int]] = {}
        for partition_id in topic_metadata.partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition_id),
                timeout=KAFKA_METADATA_TIMEOUT_SECONDS,
            )
            if low < 0 or high < 0:
                return None

            partition = str(partition_id)
            # If a partition has not appeared in the progress file yet, begin
            # measuring from its oldest retained offset.
            next_offset = stored_topic_offsets.get(partition, low)
            # High is exclusive; offsets below low have already expired.
            samples[partition] = {
                "next_offset": next_offset,
                "low_watermark": low,
                "high_watermark": high,
                "estimated_backlog": max(0, high - max(low, next_offset)),
                "offsets_passed_retention": max(0, low - next_offset),
            }

        return samples
    except KafkaException:
        LOGGER.exception("Could not sample Kafka offsets for topic %s", topic)
        return None
    finally:
        if consumer is not None:
            consumer.close()


def delay_aggregate_columns(
    start_time: Column,
    end_time: Column,
    prefix: str,
) -> list[Column]:
    """Build Spark aggregates for nonnegative delay percentiles and coverage."""
    delay_seconds = (F.unix_micros(end_time) - F.unix_micros(start_time)) / F.lit(
        1_000_000.0
    )
    valid_delay = F.when(delay_seconds >= 0, delay_seconds)

    return [
        F.count(valid_delay).alias(f"{prefix}_sample_count"),
        F.count(F.when(delay_seconds < 0, F.lit(1))).alias(f"{prefix}_negative_count"),
        F.percentile_approx(
            valid_delay,
            [0.5, 0.95],
            DELAY_PERCENTILE_ACCURACY,
        ).alias(f"{prefix}_percentiles"),
    ]


def delay_summary(
    row: Row,
    prefix: str,
    eligible_records: int,
) -> dict[str, int | float | None]:
    """Convert one Spark delay aggregate into JSON-friendly coverage metrics."""
    sample_count = int(row[f"{prefix}_sample_count"] or 0)
    negative_count = int(row[f"{prefix}_negative_count"] or 0)
    percentiles = row[f"{prefix}_percentiles"]

    p50_seconds = percentiles[0] if percentiles is not None else None
    p95_seconds = percentiles[1] if percentiles is not None else None

    return {
        "p50_seconds": float(p50_seconds) if p50_seconds is not None else None,
        "p95_seconds": float(p95_seconds) if p95_seconds is not None else None,
        "sample_count": sample_count,
        "eligible_records": eligible_records,
        "missing_or_invalid_count": max(
            0,
            eligible_records - sample_count - negative_count,
        ),
        "negative_count": negative_count,
    }


def write_progress_snapshot(
    bronze: DataFrame,
    events: DataFrame,
    *,
    path: Path,
    topic: str,
    batch_id: int,
    bronze_records: int,
    valid_unique_events: int,
    gold_groups_refreshed: int,
    stage_seconds: dict[str, float | None],
) -> None:
    """Write the dashboard's snapshot after a microbatch finishes successfully.

    Args:
        bronze: Raw Kafka rows for this microbatch.
        events: Valid, deduplicated Silver-shaped events from the same batch.
        path: Destination for the atomic progress snapshot.
        topic: Kafka topic for the edit stream.
        batch_id: Spark's stable ID for this microbatch.
        bronze_records: Number of Kafka rows written to Bronze.
        valid_unique_events: Number of accepted events after parsing/deduping.
        gold_groups_refreshed: Number of Gold groups recalculated for this batch.
        stage_seconds: Elapsed time for each measured batch phase. ``None`` means
            that the phase was skipped for this batch.

    The saved offsets are the next offsets Spark should process, so each is the
    largest offset in the batch plus one. The file is replaced atomically only
    after the caller has completed the Bronze/Silver/Gold writes. The bounded
    batch history replaces an existing record with the same batch ID so a
    retried microbatch does not create duplicate history entries.
    """
    previous = read_json(path, {})

    # Keep offsets for partitions that did not have records in this batch.
    stored_offsets = previous.get("next_offsets", {})
    if not isinstance(stored_offsets, dict):
        raise TypeError("progress.json field 'next_offsets' must be an object")

    next_offsets: dict[str, dict[str, int]] = {}

    for topic_name, partition_offsets in stored_offsets.items():
        if not isinstance(topic_name, str) or not isinstance(partition_offsets, dict):
            raise TypeError(
                "progress.json 'next_offsets' must map topics to partition objects"
            )

        next_offsets[topic_name] = {}
        for partition, next_offset in partition_offsets.items():
            if (
                not isinstance(partition, str)
                or isinstance(next_offset, bool)
                or not isinstance(next_offset, int)
                or next_offset < 0
            ):
                raise TypeError(
                    "progress.json partition offsets must be nonnegative integers"
                )

            next_offsets[topic_name][partition] = next_offset

    # Collect one summary row per partition, not every Kafka record. The delay
    # percentiles reuse this same Spark aggregation and cover raw Bronze rows.
    batch_offsets = (
        bronze.groupBy("topic", "partition")
        .agg(
            F.max("offset").alias("max_offset"),
            F.count(F.lit(1)).alias("record_count"),
            *delay_aggregate_columns(
                F.col("received_at"),
                F.col("bronze_at"),
                "received_to_bronze",
            ),
        )
        .collect()
    )

    received_to_bronze_by_partition: dict[str, dict[str, int | float | None]] = {}
    for row in batch_offsets:
        topic_name = row["topic"]
        partition = row["partition"]
        max_offset = row["max_offset"]
        record_count = row["record_count"]

        if (
            not isinstance(topic_name, str)
            or partition is None
            or max_offset is None
            or record_count is None
        ):
            raise ValueError("Kafka batch contains a null topic, partition, or offset")

        topic_offsets = next_offsets.setdefault(topic_name, {})
        topic_offsets[str(partition)] = int(max_offset) + 1
        received_to_bronze_by_partition[str(partition)] = delay_summary(
            row,
            "received_to_bronze",
            int(record_count),
        )

    # Keep the greatest source event time seen so far, including when a batch
    # contains no valid events.
    previous_latest = previous.get("latest_source_event_time")
    latest_times: list[datetime] = []

    if previous_latest is not None:
        if not isinstance(previous_latest, str):
            raise TypeError(
                "progress.json field 'latest_source_event_time' must be a string"
            )

        parsed_previous = datetime.fromisoformat(previous_latest)
        if parsed_previous.tzinfo is None:
            parsed_previous = parsed_previous.replace(tzinfo=UTC)

        latest_times.append(parsed_previous.astimezone(UTC))

    latest_event_row = events.agg(
        F.max("event_time").alias("latest_event_time"),
        *delay_aggregate_columns(
            F.col("event_time"),
            F.col("received_at"),
            "event_to_received",
        ),
    ).first()
    batch_latest = (
        latest_event_row["latest_event_time"] if latest_event_row is not None else None
    )
    if batch_latest is not None:
        if batch_latest.tzinfo is None:
            batch_latest = batch_latest.replace(tzinfo=UTC)
        latest_times.append(batch_latest.astimezone(UTC))

    latest_source_event_time = (
        format_utc_timestamp(max(latest_times)) if latest_times else None
    )
    if latest_event_row is None:
        raise RuntimeError("Spark returned no row for the event-time summary")

    event_to_received = delay_summary(
        latest_event_row,
        "event_to_received",
        valid_unique_events,
    )

    # This is an approximate health sample, not consumer-group lag. If Kafka is
    # unavailable, keep processing and record that the sample could not be made.
    kafka_offsets = sample_kafka_offsets(next_offsets, topic)

    # Older progress files do not have history yet, so start with an empty list.
    stored_history = previous.get("recent_batches", [])
    if not isinstance(stored_history, list) or any(
        not isinstance(item, dict) for item in stored_history
    ):
        raise TypeError(
            "progress.json field 'recent_batches' must be a list of objects"
        )

    # Spark may retry a batch after its output writes succeeded. Replace its old
    # history row so the retry is recorded once rather than counted twice.
    recent_batches = [
        item for item in stored_history if item.get("batch_id") != batch_id
    ]
    batch_at = format_utc_timestamp(datetime.now(UTC))
    recent_batches.append(
        {
            "batch_id": batch_id,
            "recorded_at": batch_at,
            "bronze_records": bronze_records,
            "valid_unique_events": valid_unique_events,
            "gold_groups_refreshed": gold_groups_refreshed,
            "stage_seconds": stage_seconds,
            "kafka_offsets": kafka_offsets,
            "delay_metrics": {
                "event_to_received": event_to_received,
                "received_to_bronze_by_partition": received_to_bronze_by_partition,
            },
        }
    )
    recent_batches = recent_batches[-MAX_RECENT_BATCHES:]

    snapshot: dict[str, object] = {
        "topic": topic,
        "next_offsets": next_offsets,
        "last_successful_batch_id": batch_id,
        "last_batch_at": batch_at,
        "latest_source_event_time": latest_source_event_time,
        "last_batch_counts": {
            "bronze_records": bronze_records,
            "valid_unique_events": valid_unique_events,
            "gold_groups_refreshed": gold_groups_refreshed,
        },
        "recent_batches": recent_batches,
    }

    # Atomic replacement prevents the dashboard from reading partial JSON.
    atomic_json(path, snapshot)
