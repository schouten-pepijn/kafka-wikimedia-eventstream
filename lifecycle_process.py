"""Write lifecycle Kafka records to isolated Bronze and Silver Delta tables."""

import argparse
import logging
import os
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config import (
    LIFECYCLE_LOG_TYPES,
    LIFECYCLE_TOPIC,
    MODE,
    ROOT,
    atomic_json,
    read_json,
)
from spark_runtime import kafka_stream, spark_session

LOGGER = logging.getLogger(__name__)

# Keep lifecycle data and recovery state separate from the edit pipeline.
LIFECYCLE_ROOT = ROOT / "lifecycle"
BRONZE_PATH = LIFECYCLE_ROOT / "bronze"
SILVER_PATH = LIFECYCLE_ROOT / "silver"
CHECKPOINT_PATH = LIFECYCLE_ROOT / "checkpoint"
PROGRESS_PATH = LIFECYCLE_ROOT / "progress.json"

LIFECYCLE_PAYLOAD_SCHEMA = """
    meta STRUCT<id:STRING,dt:STRING>,
    id LONG,
    timestamp LONG,
    type STRING,
    wiki STRING,
    namespace INT,
    title STRING,
    log_id LONG,
    log_type STRING,
    log_action STRING
"""


def normalize_lifecycle(bronze: DataFrame) -> DataFrame:
    """Parse selected RecentChanges log records into one row per log action.

    Store one row per MediaWiki log action, identified by (wiki, log_id).
    Keep the stream event ID as a trace identifier, not as the table key.
    Preserve Kafka coordinates so each Silver row can be traced to Bronze.
    For duplicate (wiki, log_id) pairs, keep the lowest Kafka partition and offset.
    """
    parsed = bronze.withColumn(
        "event",
        F.from_json("raw_json", LIFECYCLE_PAYLOAD_SCHEMA),
    )

    metadata_id = F.trim(F.col("event.meta.id"))
    source_event_id = F.coalesce(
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
        F.when(
            F.col("event.wiki").isNotNull() & F.col("event.log_id").isNotNull(),
            F.concat(
                F.lit("log:"),
                F.col("event.wiki"),
                F.lit(":"),
                F.col("event.log_id").cast("string"),
            ),
        ),
    )

    # Prefer Wikimedia's ISO event time; fall back to its Unix timestamp.
    event_time = F.coalesce(
        F.try_to_timestamp(F.col("event.meta.dt")),
        F.when(
            F.col("event.timestamp").between(0, 4_102_444_800),
            F.timestamp_seconds(F.col("event.timestamp")),
        ),
    )

    selected = parsed.where(
        (F.col("event.type") == "log")
        & F.col("event.log_type").isin(*sorted(LIFECYCLE_LOG_TYPES))
    )

    normalized = selected.select(
        source_event_id.alias("source_event_id"),
        F.col("event.log_id").alias("log_id"),
        event_time.alias("event_time"),
        F.col("event.wiki").alias("wiki"),
        F.col("event.namespace").alias("namespace"),
        F.col("event.title").alias("title"),
        F.col("event.log_type").alias("log_type"),
        F.col("event.log_action").alias("log_action"),
        F.get_json_object("raw_json", "$.log_params.target").alias("target_title"),
        "topic",
        "partition",
        "offset",
    )

    # Drop malformed or incomplete lifecycle events instead of creating
    # Silver rows without an identity, timestamp, or usable title.
    valid = normalized.where(
        F.col("source_event_id").isNotNull()
        & F.col("log_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("wiki").isNotNull()
        & F.col("title").isNotNull()
        & (F.length(F.trim(F.col("title"))) > 0)
    )

    # A lifecycle log action may be redelivered with a different stream event ID.
    # Wiki plus log ID is the stable action key; keep its earliest Kafka copy.
    event_order = Window.partitionBy("wiki", "log_id").orderBy(
        "partition",
        "offset",
    )

    return (
        valid.withColumn("_event_rank", F.row_number().over(event_order))
        .where(F.col("_event_rank") == 1)
        .drop("_event_rank")
    )


def write_silver(spark: SparkSession, events: DataFrame) -> None:
    """Insert lifecycle events that are not already present in Silver."""
    destination = str(SILVER_PATH)

    # The first nonempty batch creates the table.
    if not DeltaTable.isDeltaTable(spark, destination):
        events.write.format("delta").mode("append").save(destination)
        return

    # Retries and redeliveries match the source log action, even if its stream
    # event ID changed between deliveries.
    (
        DeltaTable.forPath(spark, destination)
        .alias("target")
        .merge(
            events.alias("incoming"),
            "target.wiki = incoming.wiki AND target.log_id = incoming.log_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def write_bronze_batch(batch: DataFrame, batch_id: int) -> None:
    """Write Bronze and Silver before saving a successful batch's progress."""
    if os.environ.get("LIFECYCLE_FAIL_AFTER_BRONZE") == "1" and MODE != "demo":
        raise RuntimeError("LIFECYCLE_FAIL_AFTER_BRONZE is only allowed in demo mode")
    partition_summaries = (
        batch.groupBy("partition")
        .agg(F.count(F.lit(1)).alias("records"), F.max("offset").alias("max_offset"))
        .collect()
    )
    bronze_records = sum(int(row["records"]) for row in partition_summaries)
    if bronze_records == 0:
        return

    bronze = batch.withColumn("bronze_at", F.current_timestamp())
    # A retried batch retains its checkpoint batch ID and Delta transaction ID.
    (
        bronze.write.format("delta")
        .mode("append")
        .option("txnAppId", f"wiki-lifecycle-bronze-v1:{LIFECYCLE_TOPIC}")
        .option("txnVersion", batch_id)
        .save(str(BRONZE_PATH))
    )

    # Stop after the durable Bronze commit to exercise checkpoint recovery.
    if os.environ.get("LIFECYCLE_FAIL_AFTER_BRONZE") == "1":
        raise RuntimeError(f"Injected lifecycle failure after Bronze commit for batch {batch_id}")

    events = normalize_lifecycle(bronze).persist()
    try:
        normalized_events = events.count()
        if normalized_events:
            write_silver(bronze.sparkSession, events)

        previous = read_json(PROGRESS_PATH, {})
        next_offsets = previous.get("next_offsets", {})
        if not isinstance(next_offsets, dict):
            raise TypeError("lifecycle progress 'next_offsets' must be an object")
        topic_offsets = next_offsets.get(LIFECYCLE_TOPIC, {})
        if not isinstance(topic_offsets, dict):
            raise TypeError("lifecycle progress topic offsets must be an object")
        for row in partition_summaries:
            topic_offsets[str(row["partition"])] = int(row["max_offset"]) + 1
        next_offsets[LIFECYCLE_TOPIC] = topic_offsets
        atomic_json(
            PROGRESS_PATH,
            {
                "topic": LIFECYCLE_TOPIC,
                "next_offsets": next_offsets,
                "last_successful_batch_id": batch_id,
                "last_batch_at": datetime.now(UTC).isoformat(),
                "last_batch_counts": {
                    "bronze_records": bronze_records,
                    "normalized_events": normalized_events,
                },
            },
        )
        LOGGER.info(
            "Processed lifecycle batch=%s bronze_records=%s normalized_events=%s",
            batch_id,
            bronze_records,
            normalized_events,
        )
    finally:
        events.unpersist()


def backfill_silver(spark: SparkSession) -> None:
    """Merge the current Bronze snapshot into Silver without changing offsets.

    Run with the lifecycle stream stopped: only one writer may use Silver.
    Repeated backfills safely ignore event IDs already present in Silver.
    """
    if not DeltaTable.isDeltaTable(spark, str(BRONZE_PATH)):
        raise FileNotFoundError(f"Lifecycle Bronze table not found: {BRONZE_PATH}")
    bronze = spark.read.format("delta").load(str(BRONZE_PATH))
    events = normalize_lifecycle(bronze).persist()
    try:
        count = events.count()
        # An empty Silver table also records that existing Bronze was reviewed.
        if count or not DeltaTable.isDeltaTable(spark, str(SILVER_PATH)):
            write_silver(spark, events)
        LOGGER.info("Lifecycle Bronze backfill complete normalized_events=%s", count)
    finally:
        events.unpersist()


def main() -> None:
    """Run the lifecycle stream or backfill Silver from existing Bronze."""
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--once",
        action="store_true",
        help="Process currently available Kafka records, then exit",
    )
    modes.add_argument(
        "--backfill-silver",
        action="store_true",
        help="Merge existing Bronze into Silver with the lifecycle stream stopped",
    )
    args = parser.parse_args()

    if os.environ.get("LIFECYCLE_FAIL_AFTER_BRONZE") == "1" and MODE != "demo":
        parser.error("LIFECYCLE_FAIL_AFTER_BRONZE can only be used with LAB_MODE=demo")

    LIFECYCLE_ROOT.mkdir(parents=True, exist_ok=True)
    spark = spark_session(with_kafka=not args.backfill_silver)

    try:
        if args.backfill_silver:
            backfill_silver(spark)
            return
        # Existing progress may come from the earlier Bronze-only processor.
        # Refuse to skip its historical records when Silver does not exist.
        if PROGRESS_PATH.exists() and not DeltaTable.isDeltaTable(spark, str(SILVER_PATH)):
            raise RuntimeError(
                "Lifecycle progress exists but Silver is missing; stop all lifecycle "
                "writers and run lifecycle_process.py --backfill-silver first."
            )
        writer = (
            kafka_stream(spark, topic=LIFECYCLE_TOPIC)
            .writeStream.queryName("wikipedia-lifecycle-kafka-to-bronze")
            .outputMode("append")
            .option("checkpointLocation", str(CHECKPOINT_PATH))
            .foreachBatch(write_bronze_batch)
        )

        if args.once:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime="15 seconds")

        writer.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    main()
