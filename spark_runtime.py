"""Configure local Spark and read Kafka records for either pipeline."""

import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BOOTSTRAP, ROOT, TOPIC

# The connector's Spark and Scala versions must match the installed PySpark build.
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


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
        topic: Kafka topic that supplies the input records.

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
