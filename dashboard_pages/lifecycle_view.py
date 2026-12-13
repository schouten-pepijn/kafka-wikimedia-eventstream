"""Show captured edits around a selected lifecycle action."""

import logging
from datetime import UTC, datetime

import pandas as pd
import streamlit as st

from config import LIFECYCLE_TOPIC, MODE
from dashboard_data import (
    read_gold,
    read_lifecycle_progress,
    read_lifecycle_silver,
    read_lifecycle_snapshot,
)
from dashboard_pages.lifecycle_timeline import select_page_timeline
from dashboard_pages.lifecycle_health import TimeSignal, calculate_lifecycle_health
from dashboard_pages.pipeline_health import kafka_offset_counts

LOGGER = logging.getLogger(__name__)


def _time_label(signal: TimeSignal) -> str:
    """Format the age of an observed timestamp without guessing missing values."""
    if signal.state != "available" or signal.age_seconds is None:
        return signal.state.capitalize()
    seconds = int(signal.age_seconds)
    if seconds < 60:
        return f"{seconds}s ago"
    if seconds < 3600:
        return f"{seconds // 60}m ago"
    return f"{seconds // 3600}h ago"


def render_lifecycle_health(
    events: pd.DataFrame,
    progress: dict[str, object] | None,
) -> None:
    """Display lifecycle freshness and Kafka offsets for the current mode.

    ``events`` is the current Silver snapshot; ``progress`` is saved by Spark
    after a successful nonempty batch. Missing data remains visible as such.
    """
    # Silver event time tells us when Wikimedia emitted the newest captured
    # action. It is separate from the time Spark last completed a batch.
    newest = None if events.empty else events["event_time"].max()
    # Use strict offsets: an unknown partition cannot safely count as zero lag.
    offsets = (
        kafka_offset_counts(progress, LIFECYCLE_TOPIC, require_saved_offsets=True)
        if progress is not None
        else None
    )
    # Supply the current clock here so the calculation can be tested separately.
    health = calculate_lifecycle_health(
        progress, newest, offsets, topic=LIFECYCLE_TOPIC, now=datetime.now(UTC)
    )

    st.subheader("Lifecycle capture health")
    columns = st.columns(4)
    columns[0].metric("Last nonempty batch", _time_label(health.batch))
    columns[1].metric("Newest lifecycle event", _time_label(health.newest_event))
    columns[2].metric(
        "Approx. Kafka backlog",
        f"{health.estimated_backlog:,}" if health.estimated_backlog is not None else health.offset_state.capitalize(),
    )
    columns[3].metric(
        "Offsets passed retention",
        f"{health.offsets_passed_retention:,}" if health.offsets_passed_retention is not None else health.offset_state.capitalize(),
    )
    for label, signal in (("Last nonempty batch", health.batch), ("Newest lifecycle event", health.newest_event)):
        if signal.timestamp is not None:
            st.caption(f"{label}: {signal.timestamp:%Y-%m-%d %H:%M:%S UTC}.")
    # A quiet stream can look old even when no component has failed.
    if health.batch.stale or health.newest_event.stale:
        st.warning(
            "A timestamp is over 15 minutes old. A quiet stream or processing "
            "delay can cause this; it does not prove that the processor stopped."
        )
    if health.offsets_passed_retention is not None and health.offsets_passed_retention > 0:
        st.warning(
            "The saved lifecycle offset is behind Kafka retention. "
            "Some offsets are no longer available for processing."
        )
    st.caption(
        "The batch time updates only for nonempty batches. Kafka counts are "
        "estimates, not consumer-group lag. Source interruptions and retention "
        "can leave capture gaps; recent timestamps cannot prove complete history."
    )


def render_lifecycle_page() -> None:
    """Display lifecycle actions beside Gold edit activity for one page."""
    st.title("Page lifecycle")
    st.caption(
        "Lifecycle actions are stored separately from edit totals. "
        "Captured history can have gaps."
    )

    # Demo can also explore a bounded API sample; live follows the Kafka stream.
    source = "Kafka Silver"
    if MODE == "demo":
        source = st.radio(
            "Lifecycle data source",
            options=["Kafka Silver", "Action API sample"],
            horizontal=True,
        )

    try:
        gold = read_gold()
        if source == "Kafka Silver":
            events = read_lifecycle_silver().rename(
                columns={"log_action": "action"}
            )
            progress = read_lifecycle_progress()
            snapshot = None
        else:
            snapshot = read_lifecycle_snapshot()
            progress = None
            events = (
                pd.DataFrame(snapshot["normalized_events"])
                if snapshot is not None
                else pd.DataFrame()
            )
    except Exception:
        LOGGER.exception("Could not load lifecycle or Gold data")
        st.error("Could not load lifecycle data. Check the application logs.")
        return

    # Show health even before the first Silver event; otherwise users would not
    # see missing progress or Kafka backlog while waiting for the first batch.
    if source == "Kafka Silver":
        render_lifecycle_health(events, progress)

    if events.empty:
        if source == "Kafka Silver":
            st.info(
                "No Kafka lifecycle Silver rows are available in this mode yet. "
                "Start the lifecycle Spark processor and check its progress."
            )
        elif snapshot is None:
            st.info("No saved Action API sample is available yet.")
        else:
            st.info("The saved Action API sample contains no events.")
        return

    article_events = events.loc[events["namespace"] == 0].copy()
    if article_events.empty:
        st.info("This source contains no article-namespace lifecycle events.")
        return

    article_events["event_time"] = pd.to_datetime(
        article_events["event_time"],
        utc=True,
        errors="raise",
    )
    article_events = article_events.sort_values(
        ["event_time", "title"],
        ascending=[False, True],
    ).reset_index(drop=True)

    wikis = sorted(article_events["wiki"].dropna().unique().tolist())
    selected_wiki = st.selectbox("Wiki", wikis)
    wiki_events = article_events.loc[article_events["wiki"] == selected_wiki].copy()

    actions = sorted(wiki_events["action"].dropna().astype(str).unique().tolist())
    selected_actions = st.multiselect("Actions", actions, help="Leave empty to show all actions.")
    date_filter = st.selectbox("Event dates (UTC)", ["All available dates", "Custom range"])
    search = st.text_input("Search title or move destination").strip()

    if selected_actions:
        wiki_events = wiki_events.loc[wiki_events["action"].isin(selected_actions)]
    if date_filter == "Custom range":
        dates = st.date_input(
            "Date range (UTC)",
            value=(article_events["event_time"].min().date(), article_events["event_time"].max().date()),
            key=f"lifecycle_dates_{source}_{selected_wiki}",
        )
        if not isinstance(dates, tuple) or len(dates) != 2:
            st.info("Choose a start and end date.")
            return
        event_dates = wiki_events["event_time"].dt.date
        wiki_events = wiki_events.loc[(event_dates >= dates[0]) & (event_dates <= dates[1])]
    if search:
        title_match = wiki_events["title"].fillna("").astype(str).str.contains(search, case=False, regex=False)
        target_match = wiki_events["target_title"].fillna("").astype(str).str.contains(search, case=False, regex=False)
        wiki_events = wiki_events.loc[title_match | target_match]

    st.caption(f"Matching lifecycle events: {len(wiki_events):,}")
    if wiki_events.empty:
        st.info("No lifecycle events match these filters.")
        return

    # The log ID is stable across refreshes and is unique within each wiki.
    # Older saved samples may lack it, so use the event's visible fields as a fallback.
    labels = {}
    event_rows = {}
    for _, event in wiki_events.iterrows():
        log_id = event.get("log_id")
        if pd.notna(log_id):
            event_key = (source, str(event["wiki"]), str(log_id))
        else:
            event_key = (source, str(event["wiki"]), str(event["event_time"]), str(event["title"]), str(event["action"]), str(event.get("target_title")))
        event_rows[event_key] = event
        labels[event_key] = f"{event['event_time']:%Y-%m-%d %H:%M UTC} · {event['action']} · {event['title']}"

    # Keep the choice outside widget state: Streamlit can recreate a selectbox
    # when its options change as new events arrive.
    event_keys = list(event_rows)
    previous_key = st.session_state.get("lifecycle_event_choice")
    selected_index = event_keys.index(previous_key) if previous_key in event_rows else 0

    def remember_event_choice() -> None:
        st.session_state["lifecycle_event_choice"] = st.session_state["lifecycle_selected_event"]

    selected_key = st.selectbox(
        "Lifecycle event",
        options=event_keys,
        index=selected_index,
        format_func=labels.__getitem__,
        key="lifecycle_selected_event",
        on_change=remember_event_choice,
    )
    selected_event = event_rows[selected_key]
    title = str(selected_event["title"])
    event_time = selected_event["event_time"]

    context_minutes = st.selectbox(
        "Minutes before and after the event",
        options=[15, 30, 60],
        index=1,
    )
    start = event_time - pd.Timedelta(minutes=context_minutes)
    end = event_time + pd.Timedelta(minutes=context_minutes)

    selected_gold, selected_events = select_page_timeline(
        gold=gold,
        lifecycle_events=events,
        wiki=selected_wiki,
        title=title,
        start=start,
        end=end,
    )

    st.subheader(title)

    # Show each source's observed range separately from the selected chart window.
    source_start = article_events["event_time"].min()
    source_end = article_events["event_time"].max()

    if gold.empty:
        gold_coverage = "Gold has no captured edit rows yet."
    else:
        gold_start = gold["minute_utc"].min()
        gold_end = gold["minute_utc"].max()
        gold_coverage = (
            f"Gold rows span {gold_start:%Y-%m-%d %H:%M} "
            f"to {gold_end:%Y-%m-%d %H:%M} UTC."
        )

    if source == "Kafka Silver":
        last_batch_at = (
            progress.get("last_batch_at", "unknown")
            if progress is not None
            else "unknown"
        )
        source_coverage = (
            f"Kafka Silver events span {source_start:%Y-%m-%d %H:%M} "
            f"to {source_end:%Y-%m-%d %H:%M} UTC. "
            f"Last successful lifecycle batch: {last_batch_at}."
        )
    else:
        if snapshot is None:
            st.info("No saved Action API sample is available yet.")
            return
        sample_start = pd.to_datetime(
            snapshot["window_start"],
            utc=True,
            errors="raise",
        )
        sample_end = pd.to_datetime(
            snapshot["window_end"],
            utc=True,
            errors="raise",
        )
        source_coverage = (
            f"Action API sample window: {sample_start:%Y-%m-%d %H:%M} "
            f"to {sample_end:%Y-%m-%d %H:%M} UTC, up to "
            f"{snapshot.get('sample_limit_per_request', 'unknown')} events per request. "
            f"Sample fetched at {snapshot.get('fetched_at', 'unknown time')}."
        )

    st.caption(
        f"Source: {source}. Chart window: {start:%Y-%m-%d %H:%M} "
        f"to {end:%H:%M} UTC. {source_coverage} {gold_coverage} "
        "These are observed spans; either source may have gaps."
    )

    if selected_gold.empty:
        st.info("No captured Gold edits for this page in the selected time window.")
    else:
        # Gold has one row per change type and minute; combine them for the chart.
        edits_by_minute = (
            selected_gold.groupby("minute_utc", as_index=False)["changes"]
            .sum()
            .sort_values("minute_utc")
        )
        edits_by_minute["minute_utc"] = edits_by_minute["minute_utc"].dt.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

        chart_events = selected_events[
            ["event_time", "action", "title", "target_title"]
        ].copy()
        chart_events["event_time"] = chart_events["event_time"].dt.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        chart_events["target_title"] = chart_events["target_title"].fillna("")

        chart_spec = {
            "layer": [
                {
                    "data": {"values": edits_by_minute.to_dict("records")},
                    "mark": {"type": "bar", "color": "#4C78A8"},
                    "encoding": {
                        "x": {
                            "field": "minute_utc",
                            "type": "temporal",
                            "scale": {"type": "utc"},
                            "axis": {"title": "Time (UTC)", "format": "%H:%M"},
                        },
                        "y": {
                            "field": "changes",
                            "type": "quantitative",
                            "axis": {"title": "Captured edits"},
                        },
                        "tooltip": [
                            {
                                "field": "minute_utc",
                                "type": "temporal",
                                "title": "Minute (UTC)",
                            },
                            {
                                "field": "changes",
                                "type": "quantitative",
                                "title": "Edits",
                            },
                        ],
                    },
                },
                {
                    "data": {"values": chart_events.to_dict("records")},
                    "mark": {
                        "type": "rule",
                        "color": "#E45756",
                        "strokeDash": [4, 4],
                    },
                    "encoding": {
                        "x": {
                            "field": "event_time",
                            "type": "temporal",
                            "scale": {"type": "utc"},
                        },
                        "tooltip": [
                            {
                                "field": "event_time",
                                "type": "temporal",
                                "title": "Lifecycle time (UTC)",
                            },
                            {"field": "action", "type": "nominal"},
                            {"field": "title", "type": "nominal"},
                            {"field": "target_title", "type": "nominal"},
                        ],
                    },
                },
            ]
        }
        st.vega_lite_chart(chart_spec, width="stretch")

    if not selected_events.empty:
        st.subheader("Lifecycle events in this window")
        st.dataframe(
            selected_events[["event_time", "action", "title", "target_title"]],
            hide_index=True,
            width="stretch",
        )
