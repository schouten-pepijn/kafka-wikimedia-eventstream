"""Normalize edit events and calculate activity from Silver data."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from config import EDIT_TYPES, WIKIS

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

# Gold has one row for each UTC minute, wiki, namespace, title, and change type.
GOLD_KEYS = ["minute_utc", "wiki", "namespace", "title", "change_type"]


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
