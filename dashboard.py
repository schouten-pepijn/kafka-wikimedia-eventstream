"""Display recent Gold activity and health signals from Spark and Kafka.

This process reads Delta and JSON state directly; it does not start a Spark
session or consume Kafka records. A small metadata query reads Kafka's retained
offset bounds to estimate how much work remains for Spark.
"""

import logging
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from uuid import uuid4

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer, KafkaException, TopicPartition
from deltalake import DeltaTable

from config import BOOTSTRAP, ROOT, TOPIC, read_json
from pageviews_analysis import (
    GoldActivity,
    compare_pageviews_to_gold,
    normalize_page_title,
)
from pageviews_snapshot import (
    PageviewRecord,
    PageviewsSnapshot,
    load_pageviews_snapshot,
)

LOGGER = logging.getLogger(__name__)
WIKI_BASE_URLS = {
    "enwiki": "https://en.wikipedia.org",
    "nlwiki": "https://nl.wikipedia.org",
}
SILVER_COLUMNS = {
    "event_id",
    "event_time",
    "wiki",
    "namespace",
    "title",
    "change_type",
    "is_bot",
    "length_old",
    "length_new",
    "revision_old",
    "revision_new",
    "is_minor",
    "size_delta_bytes",
    "partition",
    "offset",
}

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
PAGEVIEWS_SNAPSHOT_PATH = (
    Path(__file__).with_name("data") / "pageviews" / "watchlist_snapshot.json"
)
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
    "enwiki": {
        118: "Draft",
        119: "Draft talk",
        828: "Module",
        829: "Module talk",
    },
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


def revision_url(wiki: object, revision_id: object) -> str | None:
    """Build a Wikipedia revision URL for a known wiki and revision ID."""
    if (
        not isinstance(wiki, str)
        or wiki not in WIKI_BASE_URLS
        or pd.isna(revision_id)
    ):
        return None

    try:
        revision_number = int(revision_id)
    except (TypeError, ValueError, OverflowError):
        return None

    # Revision IDs are positive integers; reject invalid or fractional values.
    if revision_number <= 0 or revision_number != revision_id:
        return None

    return f"{WIKI_BASE_URLS[wiki]}/w/index.php?oldid={revision_number}"


@st.cache_data(ttl=10, show_spinner=False)
def read_silver() -> pd.DataFrame:
    """Read event-level Silver rows for revision and size details.

    The dashboard refreshes more often than this cache expires, so the Delta
    table is read at most once every 10 seconds.

    Returns:
        Selected Silver columns, or an empty frame before Silver is written.

    Raises:
        ValueError: If Silver does not contain the expected columns or has
            invalid event timestamps.
    """
    silver_path = ROOT / "silver"

    if not (silver_path / "_delta_log").is_dir():
        return pd.DataFrame(columns=pd.Index(sorted(SILVER_COLUMNS)))

    silver = DeltaTable(str(silver_path)).to_pandas()
    missing_columns = SILVER_COLUMNS - set(silver.columns)
    if missing_columns:
        raise ValueError(f"Silver table is missing columns: {sorted(missing_columns)}")

    # Keep only the event details the dashboard will display or sort by.
    silver = silver.loc[:, sorted(SILVER_COLUMNS)].copy()
    # Keep nullable integer fields as integers instead of displaying them as
    # floating-point values such as ``1390677466.0`` in the revision table.
    for column in (
        "namespace",
        "length_old",
        "length_new",
        "revision_old",
        "revision_new",
        "size_delta_bytes",
        "partition",
        "offset",
    ):
        silver[column] = pd.to_numeric(silver[column], errors="raise").astype("Int64")

    silver["event_time"] = pd.to_datetime(
        silver["event_time"],
        utc=True,
        errors="coerce",
    )
    if silver["event_time"].isna().to_numpy().any():
        raise ValueError("Silver table contains an invalid event_time value")

    return silver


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


@st.cache_data(ttl=60, show_spinner=False)
def read_pageviews_snapshot() -> PageviewsSnapshot:
    """Read the validated, locally cached pageviews snapshot."""
    return load_pageviews_snapshot(PAGEVIEWS_SNAPSHOT_PATH)


def gold_activity_rows(
    gold: pd.DataFrame,
    pageview_records: tuple[PageviewRecord, ...],
) -> Iterator[GoldActivity]:
    """Yield matching article rows for the daily pageviews comparison."""
    watchlist_keys = {
        (record.wiki, normalize_page_title(record.title)) for record in pageview_records
    }
    namespace_ids = pd.to_numeric(gold["namespace"], errors="coerce")
    article_rows = gold.loc[
        (namespace_ids == 0) & gold["wiki"].notna() & gold["title"].notna()
    ].copy()
    article_rows["title_key"] = article_rows["title"].map(normalize_page_title)
    article_keys = pd.MultiIndex.from_arrays(
        [article_rows["wiki"], article_rows["title_key"]]
    )
    article_rows = article_rows.loc[article_keys.isin(watchlist_keys)]

    for row in article_rows.itertuples(index=False):
        yield GoldActivity(
            minute_utc=pd.Timestamp(row.minute_utc).to_pydatetime(),
            wiki=str(row.wiki),
            namespace=int(row.namespace),
            title=str(row.title),
            changes=int(row.changes),
        )


def render_pageviews_comparison(gold: pd.DataFrame, selected_wiki: str) -> None:
    """Show daily pageviews beside captured edits for one watchlist subject."""
    st.subheader("Watchlist pageviews and captured changes")
    try:
        snapshot = read_pageviews_snapshot()
    except FileNotFoundError:
        st.info("No pageviews snapshot yet. Run `python pageviews.py` to fetch it.")
        return
    except (OSError, TypeError, ValueError):
        LOGGER.exception("Could not read the pageviews snapshot")
        st.error("Pageviews snapshot is invalid. Check the application logs.")
        return

    comparisons = compare_pageviews_to_gold(
        snapshot.records,
        gold_activity_rows(gold, snapshot.records),
        coverage_start=gold["minute_utc"].min().to_pydatetime(),
        coverage_end=gold["minute_utc"].max().to_pydatetime(),
    )
    comparison_frame = pd.DataFrame.from_records(
        [
            {
                "subject_key": row.subject_key,
                "wiki": row.wiki,
                "title": row.title,
                "pageview_date": row.pageview_date,
                "views": row.views,
                "captured_changes": row.captured_changes,
            }
            for row in comparisons
        ],
        columns=[
            "subject_key",
            "wiki",
            "title",
            "pageview_date",
            "views",
            "captured_changes",
        ],
    )
    comparison_frame["pageview_date"] = pd.to_datetime(
        comparison_frame["pageview_date"],
        utc=True,
    )

    if comparison_frame.empty:
        st.info("The pageviews snapshot has no records to display.")
        return

    controls = st.columns(2)
    subjects = sorted(comparison_frame["subject_key"].unique().tolist())
    selected_subject = controls[0].selectbox(
        "Watchlist subject",
        options=subjects,
        key="pageviews_subject",
    )
    pageviews_window = controls[1].selectbox(
        "Pageviews date range",
        options=["Last 7 available days", "All available dates"],
        key="pageviews_date_range",
    )

    selected = comparison_frame.loc[comparison_frame["subject_key"] == selected_subject]
    if selected_wiki != "All wikis":
        selected = selected.loc[selected["wiki"] == selected_wiki]
    if pageviews_window == "Last 7 available days":
        first_date = snapshot.end_date - timedelta(days=6)
        selected = selected.loc[
            selected["pageview_date"] >= pd.Timestamp(first_date, tz="UTC")
        ]

    if selected.empty:
        st.info("No watchlist rows match the selected wiki and date range.")
        return

    gold_start = gold["minute_utc"].min().to_pydatetime().astimezone(UTC)
    gold_end = gold["minute_utc"].max().to_pydatetime().astimezone(UTC)
    st.caption(
        f"Snapshot covers {snapshot.start_date} through {snapshot.end_date} UTC; "
        f"fetched {snapshot.fetched_at.astimezone(UTC):%Y-%m-%d %H:%M UTC}. "
        f"Gold contains events from {gold_start:%Y-%m-%d %H:%M} through "
        f"{gold_end:%Y-%m-%d %H:%M} UTC. Dates outside that range have "
        "unavailable edit counts; dates inside it may still contain capture gaps. "
        "Views are Wikimedia all-access, all-agent pageviews. Captured changes "
        "come from this lab's Kafka and Spark pipeline."
    )
    if selected["captured_changes"].isna().all():
        st.warning(
            "These pageview dates do not overlap Gold's event range, so captured "
            "edit counts are unavailable rather than zero."
        )

    views_by_day = (
        selected.pivot(index="pageview_date", columns="wiki", values="views")
        .fillna(0)
        .sort_index()
    )
    changes_by_day = (
        selected.pivot(
            index="pageview_date",
            columns="wiki",
            values="captured_changes",
        )
        .fillna(0)
        .sort_index()
    )
    chart_columns = st.columns(2)
    chart_columns[0].caption("Pageviews per day")
    chart_columns[0].line_chart(views_by_day)
    chart_columns[1].caption("Captured changes per day")
    chart_columns[1].line_chart(changes_by_day)

    display_rows = selected.copy()
    display_rows["pageview_date"] = display_rows["pageview_date"].dt.strftime(
        "%Y-%m-%d"
    )
    display_rows["captured_changes"] = display_rows["captured_changes"].map(
        lambda value: "Unavailable" if pd.isna(value) else f"{int(value):,}"
    )
    st.dataframe(
        display_rows[
            ["pageview_date", "wiki", "title", "views", "captured_changes"]
        ].sort_values(["pageview_date", "wiki"]),
        hide_index=True,
        width="stretch",
    )


def render_dashboard() -> None:
    """Render Gold activity, Silver revision details, and pipeline health.

    The page combines the latest saved progress snapshot, Kafka's retained
    offset range, Gold activity aggregates, and filtered event-level Silver
    rows. Streamlit reruns this fragment every ``REFRESH_SECONDS``; it does not
    control Spark processing.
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
            namespace_ids.notna() & (namespace_ids != 0) & (namespace_ids % 2 == 0)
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

    # Read event details separately so a Silver problem does not hide Gold.
    try:
        silver = read_silver()
    except Exception:
        # Older demo Silver tables may not yet have the revision columns.
        LOGGER.exception("Could not read the Silver Delta table")
        silver = None

    selected_silver: pd.DataFrame | None = None
    if silver is not None:
        selected_silver = silver

        # Apply the same page-scope choice used for the Gold summary.
        silver_namespaces = pd.to_numeric(
            selected_silver["namespace"],
            errors="coerce",
        )
        if page_scope == "Articles":
            selected_silver = selected_silver.loc[silver_namespaces == 0]
        elif page_scope == "Talk pages":
            selected_silver = selected_silver.loc[
                silver_namespaces.notna() & (silver_namespaces % 2 == 1)
            ]
        elif page_scope == "Other pages":
            selected_silver = selected_silver.loc[
                silver_namespaces.notna()
                & (silver_namespaces != 0)
                & (silver_namespaces % 2 == 0)
            ]

        if selected_wiki != "All wikis":
            selected_silver = selected_silver.loc[
                selected_silver["wiki"] == selected_wiki
            ]

        # Silver uses event timestamps; Gold uses the same range at minute grain.
        if window_hours is not None:
            selected_silver = selected_silver.loc[
                selected_silver["event_time"] >= cutoff
            ]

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
        render_pageviews_comparison(gold, selected_wiki)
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
    st.caption(
        "Zero means no captured changes; it may include capture gaps. Times are UTC."
    )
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

    st.subheader(f"Recent revisions · {selected_range}")
    if selected_silver is None:
        st.info(
            "Revision details are unavailable for this Silver table. "
            "It may need to be rebuilt with the revision fields."
        )
    elif selected_silver.empty:
        st.info("No revisions match these filters.")
    else:
        # Partition and offset break timestamp ties in a stable Kafka order.
        recent_revisions = selected_silver.sort_values(
            ["event_time", "partition", "offset"],
            ascending=[False, False, False],
        ).head(50).copy()

        # Build links using each row's wiki so IDs open on the right Wikipedia.
        recent_revisions["revision_old_link"] = [
            revision_url(wiki, revision_id)
            for wiki, revision_id in zip(
                recent_revisions["wiki"],
                recent_revisions["revision_old"],
                strict=True,
            )
        ]
        recent_revisions["revision_new_link"] = [
            revision_url(wiki, revision_id)
            for wiki, revision_id in zip(
                recent_revisions["wiki"],
                recent_revisions["revision_new"],
                strict=True,
            )
        ]

        st.dataframe(
            recent_revisions[
                [
                    "event_time",
                    "wiki",
                    "namespace",
                    "title",
                    "change_type",
                    "length_old",
                    "length_new",
                    "size_delta_bytes",
                    "revision_old_link",
                    "revision_new_link",
                    "is_minor",
                    "is_bot",
                ]
            ],
            column_config={
                "revision_old_link": st.column_config.LinkColumn(
                    "Old revision",
                    display_text=r".*oldid=(\d+)",
                ),
                "revision_new_link": st.column_config.LinkColumn(
                    "New revision",
                    display_text=r".*oldid=(\d+)",
                ),
            },
            hide_index=True,
            width="stretch",
        )

    st.subheader(f"Edit size change distribution · {selected_range}")

    if selected_silver is None:
        st.info("Edit size details are unavailable for this Silver table.")
    else:
        size_edits = selected_silver.loc[
            (selected_silver["change_type"] == "edit")
            & selected_silver["size_delta_bytes"].notna()
        ].copy()

        if size_edits.empty:
            st.info("No edits with known size changes match these filters.")
        else:
            # Right-inclusive bins give zero its own bucket for integer deltas.
            bins = [
                float("-inf"),
                -10_000,
                -1_000,
                -100,
                -1,
                0,
                100,
                1_000,
                10_000,
                float("inf"),
            ]
            labels = [
                "<= -10,000",
                "-9,999 to -1,000",
                "-999 to -100",
                "-99 to -1",
                "0",
                "1 to 100",
                "101 to 1,000",
                "1,001 to 10,000",
                "> 10,000",
            ]

            buckets = pd.cut(
                size_edits["size_delta_bytes"].astype("int64"),
                bins=bins,
                labels=labels,
                include_lowest=True,
            )
            size_counts = buckets.value_counts(sort=False).rename("edits").to_frame()
            size_counts.index.name = "Size change (bytes)"

            st.bar_chart(size_counts)
            st.caption(
                "Positive values mean the recorded page size grew; negative values "
                "mean it shrank. Zero means the byte length stayed the same."
            )

    render_pageviews_comparison(gold, selected_wiki)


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
