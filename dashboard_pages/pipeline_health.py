"""Current Kafka/Spark status and recent pipeline health history."""

from datetime import UTC, datetime

import pandas as pd
import streamlit as st

from dashboard_data import read_progress
from dashboard_pages.batch_history import BATCH_STAGE_NAMES, batch_history_frames
from dashboard_pages.kafka_health import kafka_offset_counts
RECENT_BATCH_HISTORY_LIMIT = 100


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
