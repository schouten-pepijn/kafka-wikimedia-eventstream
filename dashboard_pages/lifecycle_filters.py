"""Filter lifecycle rows and build stable event choices for the dashboard."""

from collections.abc import Sequence
from datetime import date

import pandas as pd


def filter_lifecycle_events(
    events: pd.DataFrame,
    *,
    actions: Sequence[str],
    dates: tuple[date, date] | None,
    search: str,
) -> pd.DataFrame:
    """Filter one wiki's events by action, inclusive UTC dates, and literal text.

    The caller supplies UTC event timestamps. An empty action selection or a
    missing date range accepts all values for that filter.
    """
    if actions:
        events = events.loc[events["action"].isin(actions)]
    if dates is not None:
        start, end = dates
        event_dates = events["event_time"].dt.date
        events = events.loc[(event_dates >= start) & (event_dates <= end)]
    if search:
        titles = events["title"].fillna("").astype(str)
        targets = events["target_title"].fillna("").astype(str)
        events = events.loc[
            titles.str.contains(search, case=False, regex=False)
            | targets.str.contains(search, case=False, regex=False)
        ]
    return events


def lifecycle_event_options(
    events: pd.DataFrame,
    source: str,
) -> tuple[dict[tuple[str, ...], pd.Series], dict[tuple[str, ...], str]]:
    """Return event rows and labels keyed by source and stable log identity."""
    # The log ID is stable across refreshes and is unique within each wiki.
    # Older saved samples may lack it, so use the event's visible fields as a fallback.
    labels: dict[tuple[str, ...], str] = {}
    event_rows: dict[tuple[str, ...], pd.Series] = {}
    for _, event in events.iterrows():
        log_id = event.get("log_id")
        if pd.notna(log_id):
            event_key = (source, str(event["wiki"]), str(log_id))
        else:
            event_key = (
                source,
                str(event["wiki"]),
                str(event["event_time"]),
                str(event["title"]),
                str(event["action"]),
                str(event.get("target_title")),
            )
        event_rows[event_key] = event
        labels[event_key] = (
            f"{event['event_time']:%Y-%m-%d %H:%M UTC} ? "
            f"{event['action']} ? {event['title']}"
        )
    return event_rows, labels
