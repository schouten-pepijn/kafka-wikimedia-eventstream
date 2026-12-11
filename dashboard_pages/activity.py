"""Activity filters, summary metrics, and Gold activity charts."""

from dataclasses import dataclass

import pandas as pd
import streamlit as st

TIME_RANGES_HOURS: dict[str, int | None] = {
    "Last hour": 1,
    "Last 6 hours": 6,
    "Last 24 hours": 24,
    "Last 7 days": 24 * 7,
    "All available dates": None,
}


@dataclass(frozen=True)
class ActivitySelection:
    """Filters chosen on Activity, returned for the existing explorer section."""

    page_scope: str
    selected_wiki: str
    selected_range: str
    window_hours: int | None
    cutoff: pd.Timestamp | None
    selected_gold: pd.DataFrame


def render_activity(gold: pd.DataFrame) -> ActivitySelection:
    """Render Activity filters and Gold charts, returning the selected filters."""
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

    selected, cutoff, window_hours = filter_gold(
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
        "at most every 10 seconds."
    )

    if selected.empty:
        st.info("No Gold activity matches these filters.")
    else:
        render_activity_summary(selected, selected_range)

    return ActivitySelection(
        page_scope=page_scope,
        selected_wiki=selected_wiki,
        selected_range=selected_range,
        window_hours=window_hours,
        cutoff=cutoff,
        selected_gold=selected,
    )


def filter_gold(
    gold: pd.DataFrame,
    page_scope: str,
    selected_wiki: str,
    selected_range: str,
) -> tuple[pd.DataFrame, pd.Timestamp | None, int | None]:
    """Apply Activity's page, wiki, and event-time filters to Gold."""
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

    window_hours = TIME_RANGES_HOURS[selected_range]
    if window_hours is None:
        return filtered, None, None

    # Gold timestamps are UTC; compare them with a UTC cutoff.
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(value=window_hours, unit="h")
    selected = filtered.loc[filtered["minute_utc"] >= cutoff]
    return selected, cutoff, window_hours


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
        .sort_values(
            ["changes", "wiki", "namespace_label", "title"],
            ascending=[False, True, True, True],
        )
        .head(10)
    )
    st.dataframe(top_pages, hide_index=True, width="stretch")
