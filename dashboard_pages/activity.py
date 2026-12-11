"""Activity filters, summary metrics, and Gold activity charts."""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime

import pandas as pd
import streamlit as st

from dashboard_data import read_gold
from dashboard_pages.trending import analyze_trending_pages, build_trend_windows

LOGGER = logging.getLogger(__name__)

TIME_RANGES_HOURS: dict[str, int | None] = {
    "Last hour": 1,
    "Last 6 hours": 6,
    "Last 24 hours": 24,
    "Last 7 days": 24 * 7,
    "All available dates": None,
}


@dataclass(frozen=True)
class ActivitySelection:
    """Filters used to scope Gold summaries and corresponding Silver rows."""

    page_scope: str
    selected_wiki: str
    selected_range: str
    cutoff: pd.Timestamp | None
    selected_gold: pd.DataFrame


def render_activity(gold: pd.DataFrame) -> None:
    """Render Activity filters, trends, and Gold charts."""
    selection = render_activity_filters(gold, key_prefix="activity")
    render_trending_section(gold, selection)

    if selection.selected_gold.empty:
        st.info("No Gold activity matches these filters.")
    else:
        render_activity_summary(selection.selected_gold, selection.selected_range)


def render_trending_section(
    gold: pd.DataFrame,
    selection: ActivitySelection,
) -> None:
    """Show pages with unusually high change activity in the latest 15 minutes."""
    st.subheader("Trending pages · last 15 minutes")

    # Apply the selected page scope and wiki, but let trend analysis apply its
    # own fixed 15-minute and 45-minute time windows.
    trend_gold, _ = filter_gold(
        gold,
        selection.page_scope,
        selection.selected_wiki,
        "All available dates",
    )
    windows = build_trend_windows(datetime.now(UTC))
    analysis = analyze_trending_pages(trend_gold, windows)

    st.caption(
        "A page needs at least 5 changes in the latest 15 complete minutes. "
        "Trending pages have at least twice their average change count from "
        "the preceding 45 minutes. New activity means no changes were recorded "
        "for that page in the baseline window. History checks confirm the stored "
        "time span, but cannot detect gaps in capture."
    )

    if not analysis.history_available:
        st.info("Trend results need Gold history reaching back at least 60 minutes.")
    elif analysis.candidates.empty:
        st.info("No pages meet the current trending thresholds.")
    else:
        st.dataframe(analysis.candidates, hide_index=True, width="stretch")


def render_activity_filters(
    gold: pd.DataFrame,
    *,
    key_prefix: str,
) -> ActivitySelection:
    """Render shared page, wiki, and time filters and select matching Gold rows.

    Widget keys are page-specific; permanent session values survive navigation.
    """
    defaults = {
        "page_scope": "Articles",
        "wiki": "All wikis",
        "event_time_range": "Last 24 hours",
    }
    for name, default in defaults.items():
        shared_key = f"shared_{name}"
        widget_key = f"{key_prefix}_{name}"
        if shared_key not in st.session_state:
            st.session_state[shared_key] = default
        st.session_state[widget_key] = st.session_state[shared_key]

    def save_filter(name: str) -> None:
        st.session_state[f"shared_{name}"] = st.session_state[f"{key_prefix}_{name}"]

    filters = st.columns(3)
    page_scope = filters[0].selectbox(
        "Page scope",
        options=["Articles", "Talk pages", "Other pages", "All captured pages"],
        key=f"{key_prefix}_page_scope",
        on_change=save_filter,
        args=("page_scope",),
    )
    available_wikis = sorted(gold["wiki"].dropna().unique().tolist())
    if st.session_state[f"{key_prefix}_wiki"] not in ["All wikis", *available_wikis]:
        st.session_state[f"{key_prefix}_wiki"] = "All wikis"
        st.session_state["shared_wiki"] = "All wikis"
    selected_wiki = filters[1].selectbox(
        "Wiki",
        options=["All wikis", *available_wikis],
        key=f"{key_prefix}_wiki",
        on_change=save_filter,
        args=("wiki",),
    )
    selected_range = filters[2].selectbox(
        "Event time range",
        options=list(TIME_RANGES_HOURS),
        index=2,
        key=f"{key_prefix}_event_time_range",
        on_change=save_filter,
        args=("event_time_range",),
    )

    selected, cutoff = filter_gold(
        gold,
        page_scope,
        selected_wiki,
        selected_range,
    )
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
        "at most every 10 seconds. Time ranges include the full starting UTC minute."
    )

    return ActivitySelection(
        page_scope=page_scope,
        selected_wiki=selected_wiki,
        selected_range=selected_range,
        cutoff=cutoff,
        selected_gold=selected,
    )


def render_activity_page() -> None:
    """Read and render the Activity page."""
    st.title("Activity")
    try:
        gold = read_gold()
    except Exception:
        # Delta reads are an application boundary; keep the page usable and log
        # the traceback so a developer can diagnose the underlying failure.
        LOGGER.exception("Could not read the Gold Delta table for Activity")
        st.error("Could not read Gold data. Check the application logs.")
        return

    if gold.empty:
        st.info("Waiting for Spark to write Gold data.")
        return

    render_activity(gold)


def filter_gold(
    gold: pd.DataFrame,
    page_scope: str,
    selected_wiki: str,
    selected_range: str,
) -> tuple[pd.DataFrame, pd.Timestamp | None]:
    """Apply Activity's page, wiki, and event-time filters to Gold."""
    # Keep namespace IDs in a pandas Series, even when the source column uses
    # Arrow-backed storage, so the masks below have consistent Series methods.
    namespace_ids = pd.Series(
        pd.to_numeric(gold["namespace"], errors="coerce"),
        index=gold.index,
        dtype="Int64",
    )
    filtered = gold
    if page_scope == "Articles":
        filtered = filtered.loc[namespace_ids == 0]
    elif page_scope == "Talk pages":
        filtered = filtered.loc[namespace_ids.notna() & namespace_ids.mod(2).eq(1)]
    elif page_scope == "Other pages":
        filtered = filtered.loc[
            namespace_ids.notna() & namespace_ids.ne(0) & namespace_ids.mod(2).eq(0)
        ]
    if selected_wiki != "All wikis":
        filtered = filtered.loc[filtered["wiki"] == selected_wiki]

    window_hours = TIME_RANGES_HOURS[selected_range]
    if window_hours is None:
        return filtered, None

    # Gold timestamps are UTC; compare them with a UTC cutoff.
    cutoff = (
        pd.Timestamp.now(tz="UTC") - pd.Timedelta(value=window_hours, unit="h")
    ).floor("min")
    selected = filtered.loc[filtered["minute_utc"] >= cutoff]
    return selected, cutoff


def render_activity_summary(selected: pd.DataFrame, selected_range: str) -> None:
    """Render the Activity metrics, minute chart, and top-pages table."""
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

    # Compare edit volume over time for each selected wiki.
    activity = (
        selected.groupby(["minute_utc", "wiki"], as_index=False)["changes"]
        .sum()
        .pivot(index="minute_utc", columns="wiki", values="changes")
        .fillna(0)
        .sort_index()
    )
    # Fill gaps between observed minutes; a zero may also reflect a capture gap.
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
        .sort_values(by="title", kind="stable")
        .sort_values(by="namespace_label", kind="stable")
        .sort_values(by="wiki", kind="stable")
        .sort_values(by="changes", ascending=False, kind="stable")
        .head(10)
    )
    st.dataframe(top_pages, hide_index=True, width="stretch")
