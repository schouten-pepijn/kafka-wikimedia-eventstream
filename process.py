"""Read Kafka records into Bronze, curate events into Silver, and refresh Gold."""

import argparse
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from py4j.java_gateway import pre_server_shutdown
from pyspark.sql import DataFrame, SparkSession, Window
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

# Describe the event fields that Spark should read from each JSON message.
PAYLOAD_SCHEMA = (
    "meta STRUCT<id:STRING,dt:STRING,domain:STRING>, "
    "id LONG, timestamp LONG, wiki STRING, title STRING, type STRING, bot BOOLEAN"
)

GOLD_KEYS = ["minute_utc", "wiki", "title", "change_type"]

# This connector version must match Spark 4.0.1 and Scala 2.13
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def format_utc_timestamp(value: datetime) -> str:
    """Format a datetime as an ISO timestamp in UTC."""
    # Spark timestamps can arrive as naive Python datetimes. The Spark session
    # uses UTC, so treat a naive value as UTC before formatting it.
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)

    return value.astimezone(tz=UTC).isoformat().replace("+00:00", "Z")


def write_progress_snapshot(
    bronze: DataFrame,
    events: DataFrame,
    *,
    batch_id: int,
    bronze_records: int,
    valid_unique_events: int,
    gold_groups_refreshed: int,
) -> None:
    """Atomically save the latest fully processed Kafka offsets and batch stats."""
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

    # Collect only one aggregated row per topic and partition, not every record.
    batch_offsets = (
        bronze.groupBy("topic", "partition")
        .agg(F.max("offset").alias("max_offset"))
        .collect()
    )

    for row in batch_offsets:
        topic_name = row["topic"]
        partition = row["partition"]
        max_offset = row["max_offset"]

        if not isinstance(topic_name, str) or partition is None or max_offset is None:
            raise ValueError("Kafka batch contains a null topic, partition, or offset")

        topic_offsets = next_offsets.setdefault(topic_name, {})
        topic_offsets[str(partition)] = int(max_offset) + 1

    # Keep the greatest source event time seen so far, including when a batch
    # contains no valid events.
    previous_latest = previous.get("latest_source_event_time")
    latest_times: list[datetime] = []

    if previous_latest is not None:
        if not isinstance(previous_latest, str):
            raise TypeError(
                "progress.json field 'latest_source_event_time' must be a string"
            )

        parsed_previous = datetime.fromisoformat(previous_latest.replace("Z", "+00:00"))
        if parsed_previous.tzinfo is None:
            parsed_previous = parsed_previous.replace(tzinfo=UTC)

        latest_times.append(parsed_previous.astimezone(UTC))

    batch_latest = events.agg(F.max("event_time").alias("latest_event_time")).first()[
        "latest_event_time"
    ]
    if batch_latest is not None:
        if batch_latest.tzinfo is None:
            batch_latest = batch_latest.replace(tzinfo=UTC)
        latest_times.append(batch_latest.astimezone(UTC))

    latest_source_event_time = (
        format_utc_timestamp(max(latest_times)) if latest_times else None
    )

    snapshot: dict[str, object] = {
        "topic": TOPIC,
        "next_offsets": next_offsets,
        "last_successful_batch_id": batch_id,
        "last_batch_at": format_utc_timestamp(datetime.now(UTC)),
        "latest_source_event_time": latest_source_event_time,
        "last_batch_counts": {
            "bronze_records": bronze_records,
            "valid_unique_events": valid_unique_events,
            "gold_groups_refreshed": gold_groups_refreshed,
        },
    }

    # Atomic replacement prevents the dashboard from reading partial JSON.
    atomic_json(progress_path, snapshot)


def spark_session(*, with_kafka: bool = True) -> SparkSession:
    """Start local Spark with Delta and the Kafka source connector."""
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


def kafka_stream(spark: SparkSession) -> DataFrame:
    """Read the selected Kafka topic as a stream of raw records."""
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
        .option("subscribe", TOPIC)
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
    """Parse valid Wikipedia edits from Bronze without writing another table."""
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

    # Give the parsed fields clear names and retain Kafka coordinates for tracing.
    edits = selected.select(
        event_id.alias("event_id"),
        event_time.alias("event_time"),
        F.col("event.wiki").alias("wiki"),
        F.col("event.title").alias("title"),
        F.col("event.type").alias("change_type"),
        F.coalesce(F.col("event.bot"), F.lit(False)).alias("is_bot"),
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


def write_silver(
    spark: SparkSession,
    events: DataFrame,
    silver_path: Path,
    *,
    replace: bool = False,
) -> None:
    """Upsert a nonempty batch, or replace Silver during replay."""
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
    """Recompute absolute Gold counts for the minutes touched by new events."""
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

    # Recount all Silver events in each affected group, including late arrivals.
    affected_silver = silver_by_minute.join(
        affected_keys,
        on=GOLD_KEYS,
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
    """Write Gold totals; replace the table only for a full replay."""
    destination = str(gold_path)

    if replace:
        # Replay recalculates every Gold group from the complete Silver snapshot.
        totals.write.format("delta").mode("overwrite").save(destination)
        return

    # Create the streaming Gold table on its first nonempty batch.
    if not DeltaTable.isDeltaTable(spark, destination):
        totals.write.format("delta").mode("append").save(destination)
        return

    condition = " AND ".join(f"target.{key} = incoming.{key}" for key in GOLD_KEYS)

    (
        DeltaTable.forPath(spark, destination)
        .alias("target")
        .merge(totals.alias("incoming"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def replay_bronze(spark: SparkSession, name: str) -> None:
    """Rebuild isolated Silver and Gold tables from the mode's Bronze table."""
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


def write_bronze_batch(batch: DataFrame, batch_id: int) -> None:
    """Write one Kafka batch, then record progress after all writes succeed."""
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

                silver = spark.read.format("delta").load(str(ROOT / "silver"))
                # Cache Gold totals so counting and writing reuse the Silver scan.
                phase_started_at = perf_counter()
                totals = aggregate_gold(silver, events).persist()
                try:
                    gold_groups_refreshed = totals.count()
                    gold_aggregation_seconds = perf_counter() - phase_started_at
                    if gold_groups_refreshed > 0:
                        phase_started_at = perf_counter()
                        write_gold(spark, totals, ROOT / "gold")
                        gold_write_seconds = perf_counter() - phase_started_at
                finally:
                    totals.unpersist()

            # Invalid-only batches still advance progress after Bronze succeeds.
            # For valid batches this runs only after Silver and Gold have succeeded.
            phase_started_at = perf_counter()
            write_progress_snapshot(
                bronze,
                events,
                batch_id=batch_id,
                bronze_records=bronze_records,
                valid_unique_events=valid_unique_events,
                gold_groups_refreshed=gold_groups_refreshed,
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
    """Run streaming ingestion or rebuild curated tables from Bronze."""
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

    # Replay reads Delta only; streaming modes also load the Kafka connector.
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
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime="15 seconds")

        writer.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
