"""Display recent Gold activity and health signals from Spark and Kafka.

This process reads Delta and JSON state directly; it does not start a Spark
session or consume Kafka records. A small metadata query reads Kafka's retained
offset bounds to estimate how much work remains for Spark.
"""

import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import cast
from uuid import uuid4

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer, KafkaException, TopicPartition
from deltalake import DeltaTable

from config import BOOTSTRAP, ROOT, TOPIC, read_json

LOGGER = logging.getLogger(__name__)

GOLD_COLUMNS = {
    "minute_utc",
    "wiki",
    "namespace",
    "title",
    "change_type",
    "changes",
    "bot_changes",
}
REFRESH_SECONDS = 5
TIME_RANGES_HOURS: dict[str, int | None] = {
    "Last hour": 1,
    "Last 6 hours": 6,
    "Last 24 hours": 24,
    "Last 7 days": 24 * 7,
    "All available dates": None,
}
NAMESPACE_LABELS = {
    0: "Articles",
    1: "Talk",
    2: "User",
    3: "User talk",
    4: "Wikipedia project",
    5: "Wikipedia project talk",
    6: "File",
    7: "File talk",
    8: "MediaWiki",
    9: "MediaWiki talk",
    10: "Template",
    11: "Template talk",
    12: "Help",
    13: "Help talk",
    14: "Category",
    15: "Category talk",
}
WIKI_NAMESPACE_LABELS = {
    "enwiki": {118: "Draft", 119: "Draft talk", 828: "Module", 829: "Module talk"},
}


@st.cache_data(ttl=10, show_spinner=False)
def read_gold() -> pd.DataFrame:
    """Read Gold into pandas, or return an empty frame before the first write.

    The cached snapshot can be up to 10 seconds old.

    Raises:
        ValueError: If the table is missing required columns or has invalid
            minute timestamps.
    """
    gold_path = ROOT / "gold"

    # Spark creates this folder when it first writes the Gold Delta table.
    if not (gold_path / "_delta_log").is_dir():
        # Pandas types columns as an Index/axis, so build one explicitly.
        return pd.DataFrame(columns=pd.Index(sorted(GOLD_COLUMNS)))

    gold = DeltaTable(str(gold_path)).to_pandas()
    missing_columns = GOLD_COLUMNS - set(gold.columns)
    if missing_columns:
        raise ValueError(f"Gold table is missing columns: {sorted(missing_columns)}")

    # Make the chart's time axis consistently UTC.
    gold["minute_utc"] = pd.to_datetime(
        gold["minute_utc"],
        utc=True,
        errors="coerce",
    )
    if gold["minute_utc"].isna().to_numpy().any():
        raise ValueError("Gold table contains an invalid minute_utc value")

    gold["changes"] = pd.to_numeric(gold["changes"], errors="raise")
    # Keep namespace IDs for filtering and add a readable label for tables.
    namespace_ids = pd.to_numeric(gold["namespace"], errors="coerce").astype("Int64")
    gold["namespace_label"] = namespace_ids.map(NAMESPACE_LABELS).fillna(
        namespace_ids.astype("string").radd("Namespace ")
    )
    for wiki, labels in WIKI_NAMESPACE_LABELS.items():
        for namespace_id, label in labels.items():
            gold.loc[
                (gold["wiki"] == wiki) & (namespace_ids == namespace_id),
                "namespace_label",
            ] = label
    gold["namespace_label"] = gold["namespace_label"].fillna("Unknown namespace")
    return gold


def read_progress() -> dict[str, object] | None:
    """Read Spark's JSON progress file, or return ``None`` if it cannot be used.

    A missing or malformed snapshot should make health metrics unavailable,
    not prevent the rest of the dashboard from rendering.
    """
    try:
        progress = read_json(ROOT / "progress.json", {})
    except (OSError, TypeError, ValueError):
        LOGGER.exception("Could not read the Spark progress snapshot")
        return None

    return progress or None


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
) -> tuple[int, int] | None:
    """Estimate retained backlog from Kafka watermarks and Spark's next offsets.

    Args:
        progress: Snapshot written after Spark completed its last microbatch.

    Returns:
        ``(backlog, passed_retention)`` or ``None`` when the snapshot or Kafka
        metadata is unavailable. Backlog counts retained offsets Spark has not
        reached. Passed-retention counts offsets Kafka has already deleted.
        This is not Kafka consumer-group lag because this dashboard does not
        join or maintain a consumer group.
    """
    all_offsets = progress.get("next_offsets")
    if not isinstance(all_offsets, dict):
        return None

    topic_offsets = all_offsets.get(TOPIC)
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
            topic_metadata = consumer.list_topics(TOPIC, timeout=5).topics.get(TOPIC)
            if topic_metadata is None or topic_metadata.error is not None:
                return None

            backlog = 0
            passed_retention = 0

            for partition_id in topic_metadata.partitions:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(TOPIC, partition_id),
                    timeout=5,
                )
                if low < 0 or high < 0:
                    return None

                # If Spark has not recorded this partition yet, treat its oldest
                # currently retained offset as the next one to process.
                next_offset = topic_offsets.get(str(partition_id), low)
                if (
                    isinstance(next_offset, bool)
                    or not isinstance(next_offset, int)
                    or next_offset < 0
                ):
                    return None

                # The low watermark is the first retained offset; anything
                # below it is gone and cannot be consumed from Kafka anymore.
                passed_retention += max(0, low - next_offset)

                # High is exclusive, so high - next counts the unread range.
                backlog += max(0, high - max(low, next_offset))

            return backlog, passed_retention
        finally:
            consumer.close()

    except KafkaException:
        LOGGER.exception("Could not query Kafka offsets for topic %s", TOPIC)
        return None


def render_dashboard() -> None:
    """Render current Gold activity and pipeline health in Streamlit.

    The page combines the latest saved progress snapshot, Kafka's retained
    offset range, and Gold's 24-hour event aggregates. Streamlit reruns this
    fragment every ``REFRESH_SECONDS``; it does not control Spark processing.
    """
    st.title("Wikipedia Recent Changes")
    st.caption(f"Mode: `{TOPIC.rsplit('.', maxsplit=1)[-1]}`")

    try:
        gold = read_gold()
    except Exception:
        # This is the dashboard's Delta-read boundary; log the details for
        # debugging and show a short message in the page.
        LOGGER.exception("Could not read the Gold Delta table")
        st.error("Could not read Gold data. Check the application logs.")
        return

    progress = read_progress()
    offset_counts = kafka_offset_counts(progress) if progress is not None else None

    if progress is None:
        st.warning("Spark progress is not available yet.")

    if offset_counts is None:
        backlog_label = "Unavailable"
        retention_label = "Unavailable"
    else:
        backlog_label = f"{offset_counts[0]:,}"
        retention_label = f"{offset_counts[1]:,}"

    latest_event = (
        progress.get("latest_source_event_time") if progress is not None else None
    )
    last_batch = progress.get("last_batch_at") if progress is not None else None
    batch_id = (
        progress.get("last_successful_batch_id") if progress is not None else None
    )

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

    if gold.empty:
        st.info("Waiting for Spark to write Gold data.")
        return

    # These controls compare the page type, source wiki, and event-time window.
    filters = st.columns(3)
    page_scope = filters[0].selectbox(
        "Page scope",
        options=["Articles", "Talk pages", "Other pages", "All captured pages"],
    )
    available_wikis = sorted(gold["wiki"].dropna().unique().tolist())
    selected_wiki = filters[1].selectbox(
        "Wiki",
        options=["All wikis", *available_wikis],
    )
    selected_range = filters[2].selectbox(
        "Event time range",
        options=list(TIME_RANGES_HOURS),
        index=2,
    )

    # Namespace 0 is articles; odd IDs are talk namespaces in MediaWiki.
    namespace_ids = pd.to_numeric(gold["namespace"], errors="coerce")
    filtered = gold
    if page_scope == "Articles":
        filtered = filtered.loc[namespace_ids == 0]
    elif page_scope == "Talk pages":
        filtered = filtered.loc[namespace_ids.notna() & (namespace_ids % 2 == 1)]
    elif page_scope == "Other pages":
        filtered = filtered.loc[
            namespace_ids.notna()
            & (namespace_ids != 0)
            & (namespace_ids % 2 == 0)
        ]
    if selected_wiki != "All wikis":
        filtered = filtered.loc[filtered["wiki"] == selected_wiki]

    # Gold has minute-level UTC timestamps; "All available dates" skips this filter.
    window_hours = TIME_RANGES_HOURS[selected_range]
    if window_hours is None:
        selected = filtered
    else:
        cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(value=window_hours, unit="h")
        selected = filtered.loc[filtered["minute_utc"] >= cutoff]

    available_start = gold["minute_utc"].min()
    available_end = gold["minute_utc"].max()
    st.caption(
        "Articles are namespace 0; Talk pages are odd-numbered discussion "
        "namespaces; Other pages are remaining known namespaces. All captured "
        "pages also includes unknown namespaces. Custom namespace IDs are shown "
        "numerically unless a wiki-specific name is known. "
        f"Captured Gold events span {available_start:%Y-%m-%d %H:%M} to "
        f"{available_end:%Y-%m-%d %H:%M} UTC. This range may contain gaps "
        "and does not establish complete Wikipedia coverage. Gold refreshes "
        "at most every 10 seconds."
    )

    if selected.empty:
        st.info("No Gold activity matches these filters.")
        return

    # Summarize the selected rows so each KPI follows the filters above.
    changes = int(selected["changes"].sum())
    bot_changes = int(selected["bot_changes"].sum())
    edits = int(selected.loc[selected["change_type"] == "edit", "changes"].sum())
    page_creations = int(
        selected.loc[selected["change_type"] == "new", "changes"].sum()
    )
    changed_pages = selected[["wiki", "namespace", "title"]].drop_duplicates().shape[0]
    bot_share = (100 * bot_changes / changes) if changes else 0.0

    metrics = st.columns(5)
    metrics[0].metric("Changes", f"{changes:,}")
    metrics[1].metric("Pages changed", f"{changed_pages:,}")
    metrics[2].metric("Edits", f"{edits:,}")
    metrics[3].metric("Page creations", f"{page_creations:,}")
    metrics[4].metric("Bot changes", f"{bot_changes:,}", f"{bot_share:.1f}% of changes")

    # The chart compares edit volume over time for each selected wiki.
    activity = (
        selected.groupby(["minute_utc", "wiki"], as_index=False)["changes"]
        .sum()
        .pivot(index="minute_utc", columns="wiki", values="changes")
        .fillna(0)
        .sort_index()
    )
    # Fill gaps between observed minutes only. A zero means no captured events,
    # which can also happen during a source or pipeline interruption.
    minute_index = pd.date_range(activity.index.min(), activity.index.max(), freq="min")
    activity = activity.reindex(minute_index, fill_value=0)
    activity.index.name = "minute_utc"
    st.subheader(f"Changes by minute · {selected_range}")
    st.caption("Zero means no captured changes; it may include capture gaps. Times are UTC.")
    st.line_chart(activity)

    st.subheader(f"Most changed pages · {selected_range}")
    top_pages = (
        selected.groupby(
            ["wiki", "namespace_label", "title"],
            as_index=False,
            dropna=False,
        )["changes"]
        .sum()
        .sort_values(
            ["changes", "wiki", "namespace_label", "title"],
            ascending=[False, True, True, True],
        )
        .head(10)
    )
    st.dataframe(top_pages, hide_index=True, width="stretch")


# Streamlit page settings must be set before the page writes any content.
st.set_page_config(page_title="Wikipedia Kafka Lab", layout="wide")


def dashboard_fragment() -> None:
    """Provide the no-argument function refreshed by Streamlit's fragment."""
    render_dashboard()


# Streamlit's fragment decorator is dynamically typed; preserve the callable
# signature so strict type checkers still know this fragment takes no arguments.
render_fragment = cast(
    Callable[[], None],
    st.fragment(run_every=f"{REFRESH_SECONDS}s")(dashboard_fragment),
)
render_fragment()
