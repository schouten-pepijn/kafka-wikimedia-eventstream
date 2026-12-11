"""Recent revision details, edit sizes, and pageview comparisons."""

import logging
from collections.abc import Iterator
from datetime import UTC, timedelta
from pathlib import Path

import pandas as pd
import streamlit as st

from dashboard_data import read_gold, read_silver
from dashboard_pages.activity import ActivitySelection, render_activity_filters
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
PAGEVIEWS_SNAPSHOT_PATH = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "pageviews"
    / "watchlist_snapshot.json"
)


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
    namespace_ids = pd.Series(
        pd.to_numeric(gold["namespace"], errors="coerce"),
        index=gold.index,
        dtype="Int64",
    )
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
        ]
        .sort_values(by="wiki", kind="stable")
        .sort_values(by="pageview_date", kind="stable"),
        hide_index=True,
        width="stretch",
    )


def render_page_explorer(
    gold: pd.DataFrame,
    selected_silver: pd.DataFrame | None,
    selected_wiki: str,
    selected_range: str,
) -> None:
    """Render recent revisions, edit sizes, and watchlist pageviews."""
    render_recent_revisions(selected_silver, selected_range)
    render_size_distribution(selected_silver, selected_range)
    render_pageviews_comparison(gold, selected_wiki)


def render_page_explorer_page() -> None:
    """Read and render revision, edit-size, and pageview details."""
    st.title("Page explorer")
    try:
        gold = read_gold()
    except Exception:
        LOGGER.exception("Could not read the Gold Delta table for Page explorer")
        st.error("Could not read Gold data. Check the application logs.")
        return

    if gold.empty:
        st.info("Waiting for Spark to write Gold data.")
        return

    selection = render_activity_filters(gold, key_prefix="page_explorer")
    if selection.selected_gold.empty:
        st.info("No Gold activity matches these filters.")
        render_pageviews_comparison(gold, selection.selected_wiki)
        return

    try:
        silver: pd.DataFrame | None = read_silver()
    except Exception:
        # Older demo Silver tables may not yet include the revision fields.
        LOGGER.exception("Could not read the Silver Delta table for Page explorer")
        silver = None

    selected_silver = filter_silver(silver, selection)
    render_page_explorer(
        gold,
        selected_silver,
        selection.selected_wiki,
        selection.selected_range,
    )


def filter_silver(
    silver: pd.DataFrame | None,
    selection: ActivitySelection,
) -> pd.DataFrame | None:
    """Apply Activity's page, wiki, and event-time choices to Silver rows."""
    if silver is None:
        return None

    selected = silver
    namespace_ids = pd.Series(
        pd.to_numeric(selected["namespace"], errors="coerce"),
        index=selected.index,
        dtype="Int64",
    )
    if selection.page_scope == "Articles":
        selected = selected.loc[namespace_ids == 0]
    elif selection.page_scope == "Talk pages":
        selected = selected.loc[
            namespace_ids.notna() & namespace_ids.mod(2).eq(1)
        ]
    elif selection.page_scope == "Other pages":
        selected = selected.loc[
            namespace_ids.notna()
            & namespace_ids.ne(0)
            & namespace_ids.mod(2).eq(0)
        ]

    if selection.selected_wiki != "All wikis":
        selected = selected.loc[selected["wiki"] == selection.selected_wiki]
    if selection.cutoff is not None:
        selected = selected.loc[selected["event_time"] >= selection.cutoff]
    return selected


def render_recent_revisions(
    selected_silver: pd.DataFrame | None,
    selected_range: str,
) -> None:
    """Render the latest filtered Silver revisions with old/new revision links."""
    st.subheader(f"Recent revisions · {selected_range}")
    if selected_silver is None:
        st.info(
            "Revision details are unavailable for this Silver table. "
            "It may need to be rebuilt with the revision fields."
        )
        return
    if selected_silver.empty:
        st.info("No revisions match these filters.")
        return

    # Partition and offset break timestamp ties in a stable Kafka order.
    recent_revisions = (
        selected_silver.sort_values(by="offset", ascending=False, kind="stable")
        .sort_values(by="partition", ascending=False, kind="stable")
        .sort_values(by="event_time", ascending=False, kind="stable")
        .head(50)
        .copy()
    )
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


def render_size_distribution(
    selected_silver: pd.DataFrame | None,
    selected_range: str,
) -> None:
    """Render the signed size-change distribution for filtered Silver edits."""
    st.subheader(f"Edit size change distribution · {selected_range}")
    if selected_silver is None:
        st.info("Edit size details are unavailable for this Silver table.")
        return

    size_edits = selected_silver.loc[
        (selected_silver["change_type"] == "edit")
        & selected_silver["size_delta_bytes"].notna()
    ].copy()
    if size_edits.empty:
        st.info("No edits with known size changes match these filters.")
        return

    # Each bin separates page growth, shrinkage, and unchanged byte lengths.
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
        "Positive values mean the recorded page size grew; negative values mean "
        "it shrank. Zero means the byte length stayed the same."
    )
