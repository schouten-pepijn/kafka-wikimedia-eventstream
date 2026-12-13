"""Stream Kafka records into Bronze, then build Silver and Gold Delta tables.

The normal run uses Spark's checkpoint to resume Kafka offsets. The optional
replay command reads the saved Bronze table and rebuilds separate Silver/Gold
outputs, without reading Kafka or changing the streaming checkpoint.
"""

import argparse
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, Row, SparkSession, Window
from pyspark.sql import functions as F

from config import (
    BOOTSTRAP,
    EDIT_TYPES,
    MODE,
    ROOT,
    TOPIC,
    WIKIS,
    atomic_json,
    read_json,
)

LOGGER = logging.getLogger(__name__)

# Parse the source fields used by our transformations.
# Fields absent from the payload remain null.
PAYLOAD_SCHEMA = (
    "meta STRUCT<id:STRING,dt:STRING,domain:STRING>, "
    "id LONG, timestamp LONG, wiki STRING, title STRING, "
    "type STRING, bot BOOLEAN, namespace INT, "
    "length STRUCT<old:LONG,new:LONG>, "
    "revision STRUCT<old:LONG,new:LONG>, "
    "minor BOOLEAN"
)

MAX_RECENT_BATCHES = 500
KAFKA_METADATA_TIMEOUT_SECONDS = 2
DELAY_PERCENTILE_ACCURACY = 1_000


# Gold has one row for each UTC minute, wiki, namespace, title, and change type.
GOLD_KEYS = ["minute_utc", "wiki", "namespace", "title", "change_type"]

# The connector's Spark and Scala versions must match the installed PySpark build.
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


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
    stored_topic_offsets = next_offsets.get(TOPIC)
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
            TOPIC,
            timeout=KAFKA_METADATA_TIMEOUT_SECONDS,
        ).topics.get(TOPIC)
        if topic_metadata is None or topic_metadata.error is not None:
            return None

        samples: dict[str, dict[str, int]] = {}
        for partition_id in topic_metadata.partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(TOPIC, partition_id),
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
        LOGGER.exception("Could not sample Kafka offsets for topic %s", TOPIC)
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
    progress_path = ROOT / "progress.json"
    previous = read_json(progress_path, {})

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
    kafka_offsets = sample_kafka_offsets(next_offsets)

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
        "topic": TOPIC,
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
    atomic_json(progress_path, snapshot)


def spark_session(*, with_kafka: bool = True) -> SparkSession:
    """Start the local Spark session with the settings used by the lab.

    Args:
        with_kafka: Add Spark's Kafka connector when the caller reads Kafka.
            Replay and transformation tests only need Delta, so they can pass
            ``False`` and avoid loading the extra connector.

    Returns:
        A Spark session configured for two local workers, UTC timestamps, and
        Delta Lake writes.

    Spark also needs Java. Connector and Delta artifacts are cached under the
    configured Ivy directory after the first download.
    """
    # Keep downloaded Maven files in local project data by default. Containers
    # can set SPARK_IVY_DIR to a mounted cache directory such as /ivy.
    ivy_dir = Path(os.environ.get("SPARK_IVY_DIR", str(ROOT / "spark-ivy"))).resolve()
    ivy_dir.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("WikipediaKafkaLab")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.databricks.delta.properties.defaults.enableDeletionVectors",
            "false",
        )
        .config("spark.jars.ivy", str(ivy_dir))
        .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
    )

    extra_packages = [KAFKA_PACKAGE] if with_kafka else []
    builder = configure_spark_with_delta_pip(
        builder,
        extra_packages=extra_packages,
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def kafka_stream(spark: SparkSession, topic: str = TOPIC) -> DataFrame:
    """Create a streaming DataFrame with Kafka coordinates and raw event text.

    ``startingOffsets=earliest`` applies when Spark first starts without a
    checkpoint. On later starts, the checkpoint takes precedence and tells
    Spark where to resume. Each output row retains topic, partition, and offset
    so progress can be measured and records can be traced back to Kafka.

    Args:
        spark: The configured Spark session that will read the Kafka topic.

    Returns:
        A streaming DataFrame with Kafka coordinates, the decoded message key,
        Kafka timestamp, producer receipt timestamp, and raw JSON string.
    """
    # The producer adds this header to measure source-to-Kafka delay.
    received_header = F.try_element_at(
        F.filter(
            F.col("headers"),
            lambda header: header["key"] == "received_at",
        ),
        F.lit(1),
    )

    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("includeHeaders", "true")
        .option("maxOffsetsPerTrigger", "10000")
        .load()
        .select(
            "topic",
            "partition",
            "offset",
            F.col("key").cast("string").alias("message_key"),
            F.col("timestamp").alias("kafka_ts"),
            F.try_to_timestamp(received_header["value"].cast("string")).alias(
                "received_at"
            ),
            F.col("value").cast("string").alias("raw_json"),
        )
    )


def normalize(bronze: DataFrame) -> DataFrame:
    """Turn raw Bronze JSON into one row per accepted Wikipedia event.

    Parse the configured source fields, retain the selected wikis and change
    types, and reject events missing identity, event time, or a usable title.
    Preserve namespace as a nullable integer; missing values remain unknown.

    For duplicate event IDs, keep the lowest Kafka partition and offset.
    Return a DataFrame without writing any tables.
    """
    # Malformed JSON becomes a null event, so it can be filtered out below.
    records = bronze.withColumn(
        "event",
        F.from_json("raw_json", PAYLOAD_SCHEMA),
    )

    # Prefer Wikimedia's event time; use the Unix timestamp as fallback.
    event_time = F.coalesce(
        F.try_to_timestamp(F.col("event.meta.dt")),
        F.when(
            F.col("event.timestamp").between(0, 4_102_444_800),
            F.timestamp_seconds(F.col("event.timestamp")),
        ),
    )

    # Prefer meta.id; build a stable fallback ID when that field is missing.
    metadata_id = F.trim(F.col("event.meta.id"))
    event_id = F.coalesce(
        F.when(F.length(metadata_id) > 0, metadata_id),
        F.when(
            F.col("event.id").isNotNull() & F.col("event.wiki").isNotNull(),
            F.concat(
                F.lit("rc:"),
                F.col("event.wiki"),
                F.lit(":"),
                F.col("event.id").cast("string"),
            ),
        ),
    )

    # Keep only the selected wikis and change types, excluding canary events.
    selected = records.where(
        (F.coalesce(F.col("event.meta.domain"), F.lit("")) != "canary")
        & F.col("event.wiki").isin(*sorted(WIKIS))
        & F.col("event.type").isin(*sorted(EDIT_TYPES))
    )

    length_old = F.col("event.length.old")
    length_new = F.col("event.length.new")
    change_type = F.col("event.type")

    # A size delta is meaningful only for an edit with both sizes available.
    # For page creations and unknown sizes, Spark leaves this value null.
    size_delta_bytes = F.when(
        (change_type == "edit") & length_old.isNotNull() & length_new.isNotNull(),
        length_new - length_old,
    ).cast("long")

    # Keep the fields used for analysis and the Kafka coordinates for tracing.
    edits = selected.select(
        event_id.alias("event_id"),
        event_time.alias("event_time"),
        F.col("event.wiki").alias("wiki"),
        F.col("event.namespace").alias("namespace"),
        F.col("event.title").alias("title"),
        F.col("event.type").alias("change_type"),
        F.coalesce(F.col("event.bot"), F.lit(False)).alias("is_bot"),
        length_old.alias("length_old"),
        length_new.alias("length_new"),
        F.col("event.revision.old").alias("revision_old"),
        F.col("event.revision.new").alias("revision_new"),
        F.col("event.minor").alias("is_minor"),
        size_delta_bytes.alias("size_delta_bytes"),
        "received_at",
        "topic",
        "partition",
        "offset",
    )

    valid = edits.where(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("title").isNotNull()
        & (F.length(F.trim(F.col("title"))) > 0)
    )

    # Keep the same delivery if this source event was published more than once.
    # The lowest partition and then lowest offset provide a repeatable choice.
    event_order = Window.partitionBy("event_id").orderBy("partition", "offset")

    return (
        valid.withColumn("_event_rank", F.row_number().over(event_order))
        .where(F.col("_event_rank") == 1)
        .drop("_event_rank")
    )


def summarize_activity(events: DataFrame) -> DataFrame:
    """Summarize normalized events into one row per wiki, namespace, and title.

    Args:
        events: Deduplicated events returned by normalize().

    Returns:
        Page activity counts and the latest event time for each page.
        Missing namespaces remain null and form their own groups.

    Counts describe only the supplied events. This function performs no writes.
    """
    return events.groupBy("wiki", "namespace", "title").agg(
        F.count("*").alias("changes"),
        F.sum(F.when(F.col("change_type") == "edit", 1).otherwise(0)).alias("edits"),
        F.sum(F.when(F.col("change_type") == "new", 1).otherwise(0)).alias(
            "page_creations"
        ),
        F.sum(F.col("is_bot").cast("long")).alias("bot_changes"),
        F.max("event_time").alias("latest_event_time"),
    )


def write_silver(
    spark: SparkSession,
    events: DataFrame,
    silver_path: Path,
    *,
    replace: bool = False,
) -> None:
    """Write Silver events either as a streaming upsert or a replay snapshot.

    Args:
        spark: The Spark session used for Delta table operations.
        events: Normalized events, with one row per ``event_id``.
        silver_path: Destination for the streaming or named replay table.
        replace: Overwrite the complete destination for a full replay.

    In streaming mode, ``event_id`` is the key: unseen events are inserted and
    already-seen IDs are left alone. With ``replace=True``, the complete input
    replaces the named replay table. The caller must pass normalized events.
    This function writes Delta data and returns no DataFrame.
    """
    destination = str(silver_path)

    if replace:
        # A replay is a full rebuild from Bronze, so place its Silver snapshot.
        events.write.format("delta").mode("overwrite").save(destination)
        return

    # Create the streaming Silver table on its first nonempty batch.
    if not DeltaTable.isDeltaTable(spark, destination):
        events.write.format("delta").mode("append").save(destination)
        return

    # Later streaming batches insert only event IDs Silver has not seen before.
    (
        DeltaTable.forPath(spark, destination)
        .alias("target")
        .merge(
            events.alias("incoming"),
            "target.event_id = incoming.event_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def aggregate_gold(silver: DataFrame, affected_events: DataFrame) -> DataFrame:
    """Recount full Silver totals for Gold groups touched by this batch.

    Args:
        silver: All accepted events currently stored in Silver.
        affected_events: Newly accepted events that identify groups to refresh.

    Returns:
        One row per affected Gold key, with total changes and bot changes.

    ``affected_events`` identifies which minute/wiki/namespace/title/type
    groups to refresh. Counts are calculated from all matching Silver rows,
    not just the new batch. This absolute recount makes retries safe and
    includes late events in their original event-time minute.
    """
    # Spark's session timezone is UTC, so these minute buckets are UTC.
    silver_by_minute = silver.withColumn(
        "minute_utc",
        F.date_trunc("minute", F.col("event_time")),
    )

    # Find which Gold groups may have changed because of these events.
    affected_keys = (
        affected_events.withColumn(
            "minute_utc",
            F.date_trunc("minute", F.col("event_time")),
        )
        .select(*GOLD_KEYS)
        .distinct()
    )

    # A null namespace means unknown. Null-safe equality lets unknown groups
    # match themselves; ordinary equality would silently exclude those events.
    # The semi join keeps each Silver event once, even with repeated affected keys.
    affected_silver = silver_by_minute.alias("silver").join(
        affected_keys.alias("affected"),
        on=[
            F.col(f"silver.{key}").eqNullSafe(F.col(f"affected.{key}"))
            for key in GOLD_KEYS
        ],
        how="left_semi",
    )

    return affected_silver.groupBy(*GOLD_KEYS).agg(
        F.count(F.lit(1)).alias("changes"),
        F.sum(F.col("is_bot").cast("long")).alias("bot_changes"),
    )


def write_gold(
    spark: SparkSession,
    totals: DataFrame,
    gold_path: Path,
    *,
    replace: bool = False,
) -> None:
    """Write recalculated Gold groups to Delta.

    Args:
        spark: The Spark session used for Delta table operations.
        totals: Absolute counts returned by ``aggregate_gold``.
        gold_path: Destination for the streaming or named replay table.
        replace: Overwrite the complete destination for a full replay.

    Streaming mode merges totals using every column in ``GOLD_KEYS``, matching
    unknown namespaces with null-safe equality. Matching counts are replaced
    with the new absolute totals. Replay mode replaces the entire isolated
    Gold table because it recomputes from all Bronze rows.
    This function writes Delta data and returns no DataFrame.
    """
    destination = str(gold_path)

    if replace:
        # Replay recalculates every Gold group from the complete Silver snapshot.
        totals.write.format("delta").mode("overwrite").save(destination)
        return

    # Create the streaming Gold table on its first nonempty batch.
    if not DeltaTable.isDeltaTable(spark, destination):
        totals.write.format("delta").mode("append").save(destination)
        return

    # Spark SQL's <=> matches two null values. This makes retries update an
    # existing unknown-namespace group instead of inserting a duplicate row.
    condition = " AND ".join(f"target.{key} <=> incoming.{key}" for key in GOLD_KEYS)

    (
        DeltaTable.forPath(spark, destination)
        .alias("target")
        .merge(totals.alias("incoming"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def replay_bronze(spark: SparkSession, name: str) -> None:
    """Rebuild isolated Silver and Gold tables from the current Bronze snapshot.

    Args:
        spark: A Spark session with Delta support; no Kafka connector is needed.
        name: A simple replay name used under ``ROOT/replay``.

    This reads Bronze but never reads Kafka or changes the live checkpoint.
    Running the same name again overwrites only that replay's Silver and Gold
    tables, making the result repeatable for the same Bronze input.
    """
    bronze_path = ROOT / "bronze"

    if not DeltaTable.isDeltaTable(spark, str(bronze_path)):
        raise FileNotFoundError(
            f"No Bronze Delta table exists at {bronze_path}. "
            "Run the Kafka-to-Bronze stream first."
        )

    replay_root = ROOT / "replay" / name
    silver_path = replay_root / "silver"
    gold_path = replay_root / "gold"

    bronze = spark.read.format("delta").load(str(bronze_path))
    events = normalize(bronze).persist()

    try:
        bronze_count = bronze.count()
        event_count = events.count()

        # Rebuild the named replay tables from the complete Bronze snapshot.
        write_silver(spark, events, silver_path, replace=True)

        silver = spark.read.format("delta").load(str(silver_path))
        totals = aggregate_gold(silver, events)
        gold_group_count = totals.count()

        write_gold(spark, totals, gold_path, replace=True)

        LOGGER.info(
            "Replay complete name=%s bronze_records=%s silver_events=%s "
            "gold_groups=%s output=%s",
            name,
            bronze_count,
            event_count,
            gold_group_count,
            replay_root,
        )
    finally:
        events.unpersist()


def refresh_gold_for_events(spark: SparkSession, events: DataFrame) -> tuple[int, float, float]:
    """Recount affected Gold groups from Silver and return counts and timings.

    The returned values are the number of groups, aggregation time, and write
    time in seconds. Silver must already contain the current batch's events.
    """
    silver = spark.read.format("delta").load(str(ROOT / "silver"))

    # Count and write the same cached totals so Spark can reuse the Silver scan.
    phase_started_at = perf_counter()
    totals = aggregate_gold(silver, events).persist()
    try:
        group_count = totals.count()
        aggregation_seconds = perf_counter() - phase_started_at
        write_seconds = 0.0
        if group_count > 0:
            phase_started_at = perf_counter()
            write_gold(spark, totals, ROOT / "gold")
            write_seconds = perf_counter() - phase_started_at
        return group_count, aggregation_seconds, write_seconds
    finally:
        totals.unpersist()


def write_bronze_batch(batch: DataFrame, batch_id: int) -> None:
    """Process one Spark microbatch in Bronze-to-Silver-to-Gold order.

    Args:
        batch: The Kafka records Spark assigned to this microbatch.
        batch_id: Spark's stable number for this microbatch and checkpoint.

    Bronze is appended first with a transaction ID based on the topic and batch
    ID. Silver and Gold then use repeat-safe upserts. The progress snapshot is
    written last, so it never reports success before all applicable tables
    finish. A failure between Delta commits is expected to be repaired when
    Spark retries the batch with the same checkpoint.

    The function writes the three Delta layers and the progress JSON snapshot.
    """
    batch_started_at = perf_counter()
    bronze = batch.withColumn("bronze_at", F.current_timestamp()).persist()
    bronze_count_seconds = 0.0
    bronze_write_seconds = 0.0
    normalize_count_seconds = 0.0
    silver_write_seconds = 0.0
    gold_aggregation_seconds = 0.0
    gold_write_seconds = 0.0
    progress_snapshot_seconds = 0.0

    try:
        phase_started_at = perf_counter()
        bronze_records = bronze.count()
        bronze_count_seconds = perf_counter() - phase_started_at
        if bronze_records == 0:
            return

        # The checkpoint and transaction ID make a retried batch safe to write again.
        phase_started_at = perf_counter()
        (
            bronze.write.format("delta")
            .mode("append")
            # Use a new ID when intentionally rebuilding from a fresh checkpoint.
            .option(
                "txnAppId",
                os.environ.get("BRONZE_TXN_APP_ID", f"wiki-bronze-v1:{TOPIC}"),
            )
            .option("txnVersion", batch_id)
            .save(str(ROOT / "bronze"))
        )
        bronze_write_seconds = perf_counter() - phase_started_at

        # Simulate a crash after Bronze commits but before Silver and Gold run.
        if os.environ.get("FAIL_AFTER_BRONZE") == "1":
            raise RuntimeError(
                f"Injected failure after Bronze commit for batch {batch_id}"
            )

        # Normalize this batch and cache it because the count and table writes
        # use the same Spark transformation.
        spark = bronze.sparkSession
        events = normalize(bronze).persist()
        try:
            phase_started_at = perf_counter()
            valid_unique_events = events.count()
            normalize_count_seconds = perf_counter() - phase_started_at
            gold_groups_refreshed = 0

            if valid_unique_events > 0:
                phase_started_at = perf_counter()
                write_silver(spark, events, ROOT / "silver")
                silver_write_seconds = perf_counter() - phase_started_at

                (
                    gold_groups_refreshed,
                    gold_aggregation_seconds,
                    gold_write_seconds,
                ) = refresh_gold_for_events(spark, events)

            # Invalid-only batches still advance progress after Bronze succeeds.
            # For valid batches this runs only after Silver and Gold have succeeded.
            phase_started_at = perf_counter()

            stage_seconds: dict[str, float | None] = {
                "bronze_count": bronze_count_seconds,
                "bronze_write": bronze_write_seconds,
                "normalize_count": normalize_count_seconds,
                "silver_write": silver_write_seconds
                if valid_unique_events > 0
                else None,
                "gold_aggregation": gold_aggregation_seconds
                if valid_unique_events > 0
                else None,
                "gold_write": gold_write_seconds if gold_groups_refreshed > 0 else None,
            }

            write_progress_snapshot(
                bronze,
                events,
                batch_id=batch_id,
                bronze_records=bronze_records,
                valid_unique_events=valid_unique_events,
                gold_groups_refreshed=gold_groups_refreshed,
                stage_seconds=stage_seconds,
            )
            progress_snapshot_seconds = perf_counter() - phase_started_at

        finally:
            events.unpersist()

    finally:
        bronze.unpersist()

    LOGGER.info(
        "Processed batch=%s bronze_records=%s valid_unique_events=%s "
        "gold_groups_refreshed=%s bronze_count_seconds=%.3f "
        "bronze_write_seconds=%.3f normalize_count_seconds=%.3f "
        "silver_write_seconds=%.3f gold_aggregation_seconds=%.3f "
        "gold_write_seconds=%.3f progress_snapshot_seconds=%.3f "
        "foreach_batch_seconds=%.3f",
        batch_id,
        bronze_records,
        valid_unique_events,
        gold_groups_refreshed,
        bronze_count_seconds,
        bronze_write_seconds,
        normalize_count_seconds,
        silver_write_seconds,
        gold_aggregation_seconds,
        gold_write_seconds,
        progress_snapshot_seconds,
        perf_counter() - batch_started_at,
    )


def main() -> None:
    """Run the selected Spark workflow and stop the session cleanly.

    With no option, the function starts the continuous Kafka stream. ``--once``
    processes currently available records and exits; ``--replay NAME`` rebuilds
    isolated Silver/Gold tables from Bronze instead. Only one streaming writer
    should use a mode's checkpoint and output paths at a time.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    run_mode = parser.add_mutually_exclusive_group()

    run_mode.add_argument(
        "--once",
        action="store_true",
        help="Process available Kafka records, then exit",
    )
    run_mode.add_argument(
        "--replay",
        metavar="NAME",
        help="Rebuild Silver and Gold from Bronze under replay/NAME",
    )

    args = parser.parse_args()

    # Keep the test-only failure switch away from live data.
    if os.environ.get("FAIL_AFTER_BRONZE") == "1" and MODE != "demo":
        parser.error("FAIL_AFTER_BRONZE can only be used with LAB_MODE=demo")

    if args.replay is not None and (
        not args.replay
        or args.replay in {".", ".."}
        or "/" in args.replay
        or "\\" in args.replay
    ):
        parser.error("--replay NAME must be a simple directory name")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    # Replay reads Delta only; streaming modes also need the Kafka connector.
    spark = spark_session(with_kafka=args.replay is None)

    try:
        if args.replay is not None:
            replay_bronze(spark, args.replay)
            return

        writer = (
            kafka_stream(spark)
            .writeStream.queryName("wikipedia-kafka-to-bronze")
            .outputMode("append")
            .option("checkpointLocation", str(ROOT / "checkpoint"))
            .foreachBatch(write_bronze_batch)
        )

        if args.once:
            # availableNow drains current Kafka data and then ends the query.
            writer = writer.trigger(availableNow=True)
        else:
            # A processing-time trigger repeatedly checks for new Kafka records.
            writer = writer.trigger(processingTime="15 seconds")

        writer.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
