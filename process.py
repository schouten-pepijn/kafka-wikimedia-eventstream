"""Read Kafka records and save raw events to the Bronze Delta table."""

import argparse
import logging
import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BOOTSTRAP, ROOT, TOPIC

LOGGER = logging.getLogger(__name__)

# This connector version must match Spark 4.0.1 and Scala 2.13
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def spark_session() -> SparkSession:
    """Start local Spark with Delta and the Kafka source connector."""
    # Keep downloaded Maven files in local project data by default. Containers
    # can set SPARK_IVY_DIR to a mounted cache directory such as /ivy.
    ivy_dir = Path(
        os.environ.get("SPARK_IVY_DIR", str(ROOT / "spark-ivy"))
    ).resolve()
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


def write_bronze_batch(batch: DataFrame, batch_id: int) -> None:
    """Append one microbatch of raw Kafka records to Bronze."""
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

        LOGGER.info("Saved batch=%s records=%s to Bronze", batch_id, record_count)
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
