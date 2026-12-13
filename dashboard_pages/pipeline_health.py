"""Current Kafka/Spark status and recent pipeline health history."""

import logging
import math
from datetime import UTC, datetime
from uuid import uuid4

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer, KafkaException, TopicPartition

from config import BOOTSTRAP, TOPIC
from dashboard_data import read_progress

LOGGER = logging.getLogger(__name__)
BATCH_STAGE_NAMES = (
    "bronze_count",
    "bronze_write",
    "normalize_count",
    "silver_write",
    "gold_aggregation",
    "gold_write",
)
RECENT_BATCH_HISTORY_LIMIT = 100


def nonnegative_number(value: object) -> float | None:
    """Return a finite, nonnegative JSON number as a float, if valid."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None

    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) and number >= 0 else None


def nonnegative_count(value: object) -> int | None:
    """Return a nonnegative integer count, rejecting booleans and fractions."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def batch_history_frames(
    progress: dict[str, object] | None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Turn saved batch JSON into chart rows and per-partition delay rows.

    Older snapshots may have no ``recent_batches`` field, and older history
    entries may not contain the new delay metrics. Those entries still provide
    backlog and stage timing data when available; missing fields remain null.
    """
    history_columns = [
        "batch_id",
        "recorded_at",
        "estimated_backlog",
        "event_p50_seconds",
        "event_p95_seconds",
        "event_sample_count",
        "event_eligible_records",
        "event_missing_or_invalid_count",
        "event_negative_count",
        "has_delay_metrics",
        *[f"{stage}_seconds" for stage in BATCH_STAGE_NAMES],
    ]
    bronze_delay_columns = [
        "batch_id",
        "recorded_at",
        "partition",
        "p50_seconds",
        "p95_seconds",
        "sample_count",
        "eligible_records",
        "missing_or_invalid_count",
        "negative_count",
    ]
    empty_history = pd.DataFrame(columns=history_columns)
    empty_bronze_delays = pd.DataFrame(columns=bronze_delay_columns)

    raw_batches = progress.get("recent_batches") if progress is not None else None
    if not isinstance(raw_batches, list):
        return empty_history, empty_bronze_delays

    history_rows: list[dict[str, object]] = []
    bronze_delay_rows: list[dict[str, object]] = []

    for batch in raw_batches:
        if not isinstance(batch, dict):
            continue

        batch_id = nonnegative_count(batch.get("batch_id"))
        raw_recorded_at = batch.get("recorded_at")
        if not isinstance(raw_recorded_at, str):
            continue
        recorded_at = pd.to_datetime(
            raw_recorded_at,
            utc=True,
            errors="coerce",
        )
        if batch_id is None or pd.isna(recorded_at):
            continue

        # Sum partition backlogs only when every partition has a valid value.
        kafka_offsets = batch.get("kafka_offsets")
        backlog_values: list[int] = []
        backlog_is_complete = isinstance(kafka_offsets, dict) and bool(kafka_offsets)
        if isinstance(kafka_offsets, dict):
            for offset_data in kafka_offsets.values():
                backlog = (
                    nonnegative_count(offset_data.get("estimated_backlog"))
                    if isinstance(offset_data, dict)
                    else None
                )
                if backlog is None:
                    backlog_is_complete = False
                else:
                    backlog_values.append(backlog)

        delay_metrics = batch.get("delay_metrics")
        event_delay = (
            delay_metrics.get("event_to_received")
            if isinstance(delay_metrics, dict)
            else None
        )
        if not isinstance(event_delay, dict):
            event_delay = {}

        stage_seconds = batch.get("stage_seconds")
        if not isinstance(stage_seconds, dict):
            stage_seconds = {}

        history_row: dict[str, object] = {
            "batch_id": batch_id,
            "recorded_at": recorded_at,
            "estimated_backlog": (
                sum(backlog_values) if backlog_is_complete else None
            ),
            "event_p50_seconds": nonnegative_number(
                event_delay.get("p50_seconds")
            ),
            "event_p95_seconds": nonnegative_number(
                event_delay.get("p95_seconds")
            ),
            "event_sample_count": nonnegative_count(
                event_delay.get("sample_count")
            ),
            "event_eligible_records": nonnegative_count(
                event_delay.get("eligible_records")
            ),
            "event_missing_or_invalid_count": nonnegative_count(
                event_delay.get("missing_or_invalid_count")
            ),
            "event_negative_count": nonnegative_count(
                event_delay.get("negative_count")
            ),
            "has_delay_metrics": bool(event_delay),
        }
        for stage in BATCH_STAGE_NAMES:
            history_row[f"{stage}_seconds"] = nonnegative_number(
                stage_seconds.get(stage)
            )
        history_rows.append(history_row)

        bronze_delays = (
            delay_metrics.get("received_to_bronze_by_partition")
            if isinstance(delay_metrics, dict)
            else None
        )
        if not isinstance(bronze_delays, dict):
            continue

        for partition, delay in bronze_delays.items():
            if not isinstance(partition, str) or not isinstance(delay, dict):
                continue
            bronze_delay_rows.append(
                {
                    "batch_id": batch_id,
                    "recorded_at": recorded_at,
                    "partition": partition,
                    "p50_seconds": nonnegative_number(delay.get("p50_seconds")),
                    "p95_seconds": nonnegative_number(delay.get("p95_seconds")),
                    "sample_count": nonnegative_count(delay.get("sample_count")),
                    "eligible_records": nonnegative_count(
                        delay.get("eligible_records")
                    ),
                    "missing_or_invalid_count": nonnegative_count(
                        delay.get("missing_or_invalid_count")
                    ),
                    "negative_count": nonnegative_count(delay.get("negative_count")),
                }
            )

    history = pd.DataFrame.from_records(history_rows, columns=history_columns)
    bronze_delays = pd.DataFrame.from_records(
        bronze_delay_rows,
        columns=bronze_delay_columns,
    )
    for column in (
        "batch_id",
        "estimated_backlog",
        "event_sample_count",
        "event_eligible_records",
        "event_missing_or_invalid_count",
        "event_negative_count",
    ):
        history[column] = pd.to_numeric(history[column], errors="coerce").astype(
            "Int64"
        )
    for column in (
        "batch_id",
        "sample_count",
        "eligible_records",
        "missing_or_invalid_count",
        "negative_count",
    ):
        bronze_delays[column] = pd.to_numeric(
            bronze_delays[column],
            errors="coerce",
        ).astype("Int64")
    if not history.empty:
        history = history.sort_values(by="batch_id", kind="stable").sort_values(
            by="recorded_at",
            kind="stable",
        )
    if not bronze_delays.empty:
        bronze_delays = bronze_delays.sort_values(
            by="batch_id",
            kind="stable",
        ).sort_values(by="recorded_at", kind="stable")
    return history, bronze_delays


def render_pipeline_history(progress: dict[str, object] | None) -> None:
    """Show backlog, stage timing, delay percentiles, and their sample counts."""
    history, bronze_delays = batch_history_frames(progress)
    st.subheader("Pipeline health history")
    if history.empty:
        st.info("No saved Spark batch history is available yet.")
        return

    history = history.tail(RECENT_BATCH_HISTORY_LIMIT).copy()
    st.caption(
        f"Showing up to the latest {RECENT_BATCH_HISTORY_LIMIT} successful Spark "
        "batches saved in progress.json. Times are UTC."
    )

    backlog = history.dropna(subset=["estimated_backlog"])
    if not backlog.empty:
        st.markdown("**Estimated Kafka backlog by batch**")
        backlog_chart = backlog.set_index("recorded_at")[[
            "estimated_backlog"
        ]].rename(columns={"estimated_backlog": "Estimated backlog"})
        st.line_chart(backlog_chart)

    stage_columns = [
        f"{stage}_seconds"
        for stage in BATCH_STAGE_NAMES
        if history[f"{stage}_seconds"].notna().any()
    ]
    if stage_columns:
        st.markdown("**Spark stage duration by batch (seconds)**")
        stage_chart = history.set_index("recorded_at")[stage_columns].rename(
            columns=lambda name: name.removesuffix("_seconds").replace("_", " ").title()
        )
        st.line_chart(stage_chart)

    event_delays = history.dropna(
        subset=["event_p50_seconds", "event_p95_seconds"],
        how="all",
    )
    if not event_delays.empty:
        st.markdown("**Wikipedia event time to producer receipt (seconds)**")
        event_chart = event_delays.set_index("recorded_at")[
            [
                "event_p50_seconds",
                "event_p95_seconds",
            ]
        ].rename(
            columns={
                "event_p50_seconds": "p50",
                "event_p95_seconds": "p95",
            }
        )
        st.line_chart(event_chart)

    if not bronze_delays.empty:
        bronze_delays = bronze_delays.loc[
            bronze_delays["batch_id"].isin(history["batch_id"])
        ]
        if not bronze_delays.empty:
            st.markdown("**Producer receipt to Bronze (seconds, by partition)**")
            p50 = bronze_delays.pivot_table(
                index="recorded_at",
                columns="partition",
                values="p50_seconds",
                aggfunc="first",
            ).rename(columns=lambda partition: f"Partition {partition} p50")
            p95 = bronze_delays.pivot_table(
                index="recorded_at",
                columns="partition",
                values="p95_seconds",
                aggfunc="first",
            ).rename(columns=lambda partition: f"Partition {partition} p95")
            bronze_chart = pd.concat([p50, p95], axis=1).sort_index()
            if not bronze_chart.empty and bronze_chart.notna().to_numpy().any():
                st.line_chart(bronze_chart)

    coverage_rows: list[dict[str, object]] = []
    for row in history.itertuples(index=False):
        if row.has_delay_metrics:
            coverage_rows.append(
                {
                    "batch_id": row.batch_id,
                    "recorded_at": row.recorded_at,
                    "delay": "Event to producer receipt",
                    "partition": "All valid events",
                    "p50_seconds": row.event_p50_seconds,
                    "p95_seconds": row.event_p95_seconds,
                    "samples": row.event_sample_count,
                    "eligible_records": row.event_eligible_records,
                    "missing_or_invalid": row.event_missing_or_invalid_count,
                    "negative": row.event_negative_count,
                }
            )

    recent_batch_ids = set(history["batch_id"])
    for row in bronze_delays.itertuples(index=False):
        if row.batch_id not in recent_batch_ids:
            continue
        coverage_rows.append(
            {
                "batch_id": row.batch_id,
                "recorded_at": row.recorded_at,
                "delay": "Producer receipt to Bronze",
                "partition": row.partition,
                "p50_seconds": row.p50_seconds,
                "p95_seconds": row.p95_seconds,
                "samples": row.sample_count,
                "eligible_records": row.eligible_records,
                "missing_or_invalid": row.missing_or_invalid_count,
                "negative": row.negative_count,
            }
        )

    if coverage_rows:
        coverage = pd.DataFrame.from_records(coverage_rows)
        coverage = coverage.sort_values(by="partition", kind="stable").sort_values(
            by="delay",
            kind="stable",
        ).sort_values(by="batch_id", kind="stable").sort_values(
            by="recorded_at",
            kind="stable",
        )
        st.markdown("**Delay percentile sample coverage**")
        st.dataframe(
            coverage.tail(30),
            hide_index=True,
            width="stretch",
        )
        st.caption(
            "Delay percentiles use valid nonnegative samples. The coverage table "
            "shows sample counts, eligible records, missing timestamps, and "
            "negative delays excluded from the percentiles."
        )


def age_label(timestamp: object) -> str:
    """Format an ISO timestamp as a short age label such as ``12m ago``.

    Naive timestamps are treated as UTC to match Spark's session timezone.
    Future timestamps are shown as ``0s ago`` rather than a negative age.
    """
    if not isinstance(timestamp, str):
        return "Unavailable"

    try:
        parsed = datetime.fromisoformat(timestamp)
    except ValueError:
        return "Unavailable"

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)

    age_seconds = max(
        0,
        int((datetime.now(UTC) - parsed.astimezone(UTC)).total_seconds()),
    )

    if age_seconds < 60:
        return f"{age_seconds}s ago"

    if age_seconds < 3600:
        return f"{age_seconds // 60}m ago"

    return f"{age_seconds // 3600}h ago"


def kafka_offset_counts(
    progress: dict[str, object],
    topic: str = TOPIC,
    *,
    require_saved_offsets: bool = False,
) -> tuple[int, int] | None:
    """Estimate retained backlog from Kafka watermarks and Spark's next offsets.

    Args:
        progress: Snapshot written after Spark completed its last microbatch.
        topic: Kafka topic whose offsets should be examined.
        require_saved_offsets: Require an explicitly saved offset for each
            discovered partition and reject a mismatched snapshot topic.

    Returns:
        ``(backlog, passed_retention)`` or ``None`` when the snapshot or Kafka
        metadata is unavailable. Backlog counts retained offsets Spark has not
        reached. Passed-retention counts offsets Kafka has already deleted.
        This is not Kafka consumer-group lag because this dashboard does not
        join or maintain a consumer group.
    """
    if require_saved_offsets and progress.get("topic") != topic:
        return None

    all_offsets = progress.get("next_offsets")
    if not isinstance(all_offsets, dict):
        return None

    topic_offsets = all_offsets.get(topic)
    if not isinstance(topic_offsets, dict):
        return None

    try:
        # This temporary group ID is not joined: the client never subscribes,
        # assigns partitions, polls records, or commits offsets.
        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"wiki-dashboard-{uuid4()}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
            }
        )
        if consumer is None:
            return None

        try:
            topic_metadata = consumer.list_topics(topic, timeout=5).topics.get(topic)
            if topic_metadata is None or topic_metadata.error is not None:
                return None
            if require_saved_offsets and not topic_metadata.partitions:
                return None

            backlog = 0
            passed_retention = 0

            for partition_id in topic_metadata.partitions:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition_id),
                    timeout=5,
                )
                if low < 0 or high < 0:
                    return None

                # Strict lifecycle checks cannot estimate a missing partition.
                # The existing edit dashboard instead starts at Kafka's low
                # watermark when a saved offset is missing.
                if require_saved_offsets and str(partition_id) not in topic_offsets:
                    return None
                next_offset = topic_offsets.get(str(partition_id), low)
                if (
                    isinstance(next_offset, bool)
                    or not isinstance(next_offset, int)
                    or next_offset < 0
                ):
                    return None
                if require_saved_offsets and (high < low or next_offset > high):
                    return None

                # Low is the first retained offset. If Spark's next offset is
                # lower, the difference counts offsets no longer in Kafka.
                passed_retention += max(0, low - next_offset)

                # High is the next offset Kafka would write, not a record's
                # offset. Count the retained range Spark has not yet reached.
                backlog += max(0, high - max(low, next_offset))

            return backlog, passed_retention
        finally:
            consumer.close()

    except KafkaException:
        LOGGER.exception("Could not query Kafka offsets for topic %s", topic)
        return None


def render_pipeline_health(progress: dict[str, object] | None) -> None:
    """Render current Kafka/Spark status and historical batch metrics."""
    offset_counts = kafka_offset_counts(progress) if progress is not None else None

    if progress is None:
        st.warning("Spark progress is not available yet.")

    if offset_counts is None:
        backlog_label = "Unavailable"
        retention_label = "Unavailable"
    else:
        backlog_label = f"{offset_counts[0]:,}"
        retention_label = f"{offset_counts[1]:,}"

    latest_event = progress.get("latest_source_event_time") if progress else None
    last_batch = progress.get("last_batch_at") if progress else None
    batch_id = progress.get("last_successful_batch_id") if progress else None

    metric_columns = st.columns(4)
    metric_columns[0].metric(
        "Last Spark batch",
        str(batch_id) if batch_id is not None else "Unavailable",
    )
    metric_columns[1].metric("Last batch age", age_label(last_batch))
    metric_columns[2].metric("Newest event age", age_label(latest_event))
    metric_columns[3].metric("Approx. Kafka backlog", backlog_label)

    st.metric("Offsets passed by Kafka retention", retention_label)
    st.caption(
        "Backlog is an estimate based on Kafka's retained offset range and "
        "Spark's last saved next offsets. It is not a consumer-group lag value."
    )
    render_pipeline_history(progress)


def render_pipeline_health_page() -> None:
    """Read and render current Kafka/Spark status and recent batch history."""
    st.title("Pipeline health")
    render_pipeline_health(read_progress())
