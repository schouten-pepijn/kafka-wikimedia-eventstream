"""Write lifecycle Kafka records to an isolated Bronze Delta table."""

import argparse
import logging
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import LIFECYCLE_TOPIC, ROOT, atomic_json, read_json
from process import kafka_stream, spark_session

LOGGER = logging.getLogger(__name__)

# Keep lifecycle data and recovery state separate from the edit pipeline.
LIFECYCLE_ROOT = ROOT / "lifecycle"
BRONZE_PATH = LIFECYCLE_ROOT / "bronze"
CHECKPOINT_PATH = LIFECYCLE_ROOT / "checkpoint"
PROGRESS_PATH = LIFECYCLE_ROOT / "progress.json"


def write_bronze_batch(batch: DataFrame, batch_id: int) -> None:
    """Append one Kafka microbatch to lifecycle Bronze, then save progress.

    The Delta transaction ID makes a retried batch safe to write again.
    Progress is saved only after the Bronze write succeeds.
    """
    partition_summaries = (
        batch.groupBy("partition")
        .agg(
            F.count(F.lit(1)).alias("records"),
            F.max("offset").alias("max_offset"),
        )
        .collect()
    )
    bronze_records = sum(int(row["records"]) for row in partition_summaries)

    if bronze_records == 0:
        return

    bronze = batch.withColumn("bronze_at", F.current_timestamp())

    (
        bronze.write.format("delta")
        .mode("append")
        .option("txnAppId", f"wiki-lifecycle-bronze-v1:{LIFECYCLE_TOPIC}")
        .option("txnVersion", batch_id)
        .save(str(BRONZE_PATH))
    )

    previous = read_json(PROGRESS_PATH, {})
    next_offsets = previous.get("next_offsets", {})
    if not isinstance(next_offsets, dict):
        raise TypeError("lifecycle progress 'next_offsets' must be an object")

    topic_offsets = next_offsets.get(LIFECYCLE_TOPIC, {})
    if not isinstance(topic_offsets, dict):
        raise TypeError("lifecycle progress topic offsets must be an object")

    # Store the next offset to read, rather than the last offset just written.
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
            "last_batch_counts": {"bronze_records": bronze_records},
        },
    )

    LOGGER.info(
        "Saved lifecycle batch=%s bronze_records=%s offsets=%s",
        batch_id,
        bronze_records,
        topic_offsets,
    )


def main() -> None:
    """Run the isolated Kafka-to-lifecycle-Bronze stream."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process currently available Kafka records, then exit",
    )
    args = parser.parse_args()

    LIFECYCLE_ROOT.mkdir(parents=True, exist_ok=True)
    spark = spark_session()

    try:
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
