"""Stream Kafka records into Bronze, then build Silver and Gold Delta tables.

The normal run uses Spark's checkpoint to resume Kafka offsets. The optional
replay command reads the saved Bronze table and rebuilds separate Silver/Gold
outputs, without reading Kafka or changing the streaming checkpoint.
"""

import argparse
import logging
import os
from pathlib import Path
from time import perf_counter

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch_progress import write_progress_snapshot
from config import MODE, ROOT, TOPIC
from edit_transforms import GOLD_KEYS, aggregate_gold, normalize
from spark_runtime import kafka_stream, spark_session

LOGGER = logging.getLogger(__name__)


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
                path=ROOT / "progress.json",
                topic=TOPIC,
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
