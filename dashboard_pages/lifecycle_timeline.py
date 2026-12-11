"""Prepare edit and lifecycle events for a single-page timeline."""

import pandas as pd


def select_page_timeline(
    gold: pd.DataFrame,
    lifecycle_events: pd.DataFrame,
    wiki: str,
    title: str,
    start: pd.Timestamp,
    end: pd.Timestamp,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Select one page's edits and lifecycle events in the UTC window [start, end)."""
    gold_times = pd.to_datetime(gold["minute_utc"], utc=True, errors="raise")
    lifecycle_times = pd.to_datetime(
        lifecycle_events["event_time"],
        utc=True,
        errors="raise",
    )
    start_utc = pd.to_datetime(start, utc=True)
    end_utc = pd.to_datetime(end, utc=True)

    # Keep the selected page and only events inside the requested time window.
    gold_mask = (
        (gold["wiki"] == wiki)
        & (gold["namespace"] == 0)
        & (gold["title"] == title)
        & (gold_times >= start_utc)
        & (gold_times < end_utc)
    )
    lifecycle_mask = (
        (lifecycle_events["wiki"] == wiki)
        & (lifecycle_events["namespace"] == 0)
        & (lifecycle_events["title"] == title)
        & (lifecycle_times >= start_utc)
        & (lifecycle_times < end_utc)
    )

    selected_gold = gold.loc[gold_mask].copy()
    selected_events = lifecycle_events.loc[lifecycle_mask].copy()

    # Give both outputs timezone-aware timestamps for consistent plotting.
    selected_gold["minute_utc"] = gold_times.loc[gold_mask]
    selected_events["event_time"] = lifecycle_times.loc[lifecycle_mask]

    return selected_gold, selected_events
