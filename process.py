"""Read Kafka records into Bronze, curate events into Silver, and refresh Gold."""

import argparse
import logging
import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config import BOOTSTRAP, EDIT_TYPES, ROOT, TOPIC, WIKIS

LOGGER = logging.getLogger(__name__)

# Describe the event fields that Spark should read from each JSON message.
PAYLOAD_SCHEMA = (
    "meta STRUCT<id:STRING,dt:STRING,domain:STRING>, "
    "id LONG, timestamp LONG, wiki STRING, title STRING, type STRING, bot BOOLEAN"
)

GOLD_KEYS = ["minute_utc", "wiki", "title", "change_type"]


# This connector version must match Spark 4.0.1 and Scala 2.13
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def spark_session() -> SparkSession:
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

    builder = configure_spark_with_delta_pip(
        builder,
        extra_packages=[KAFKA_PACKAGE],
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


def write_silver(spark: SparkSession, events: DataFrame) -> bool:
    """Upsert unique events and return whether the input contained any rows."""
    if events.isEmpty():
        return False

    silver_path = str(ROOT / "silver")

    # Create the Delta table on its first nonempty batch.
    if not DeltaTable.isDeltaTable(spark, silver_path):
        events.write.format("delta").mode("append").save(silver_path)
        return True

    # Later batches insert only event IDs that Silver has not seen before.
    (
        DeltaTable.forPath(spark, silver_path)
        .alias("target")
        .merge(
            events.alias("incoming"),
            "target.event_id = incoming.event_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    return True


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


def write_gold(spark: SparkSession, totals: DataFrame) -> None:
    """Upsert recalculated Gold totals by their grouping keys."""
    if totals.isEmpty():
        return

    gold_path = str(ROOT / "gold")

    # Create the Delta table on its first nonempty batch.
    if not DeltaTable.isDeltaTable(spark, gold_path):
        totals.write.format("delta").mode("append").save(gold_path)
        return

    # Match each minute/wiki/title/change-type group.
    condition = " AND ".join(f"target.{key} = incoming.{key}" for key in GOLD_KEYS)

    # Replace old totals or insert a group that is new to Gold.
    (
        DeltaTable.forPath(spark, gold_path)
        .alias("target")
        .merge(totals.alias("incoming"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def write_bronze_batch(batch: DataFrame, batch_id: int) -> None:
    """Write one Kafka batch to Bronze and update Silver and Gold when valid."""
    bronze = batch.withColumn("bronze_at", F.current_timestamp()).persist()

    try:
        record_count = bronze.count()
        if record_count == 0:
            return

        # The checkpoint and transaction ID make a retried batch safe to write again.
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

        # Normalize this batch and add any new event IDs to silver.
        spark = bronze.sparkSession
        events = normalize(bronze)
        if write_silver(spark, events):
            silver = spark.read.format("delta").load(str(ROOT / "silver"))
            totals = aggregate_gold(silver, events)
            write_gold(spark, totals)

        LOGGER.info(
            "Processed batch=%s raw_records=%s",
            batch_id,
            record_count,
        )

    finally:
        bronze.unpersist()


def main() -> None:
    """Run continuous Kafka ingestion or drain currently available records."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process available Kafka records, then exit",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    spark = spark_session()
    try:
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
