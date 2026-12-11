"""Define the completed UTC minute windows used to find editing bursts."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pandas as pd

PAGE_KEYS = ["wiki", "namespace", "title"]
RECENT_WINDOW_MINUTES = 15
BASELINE_WINDOW_MINUTES = 45
MIN_RECENT_CHANGES = 5
TREND_MULTIPLIER = 2.0
BASELINE_INTERVALS = BASELINE_WINDOW_MINUTES / RECENT_WINDOW_MINUTES
TREND_RESULT_COLUMNS = (
    *PAGE_KEYS,
    "recent_changes",
    "baseline_changes",
    "baseline_15m_average",
    "trend_label",
    "rate_multiple",
)


@dataclass(frozen=True)
class TrendWindows:
    """Time ranges for recent activity and its earlier comparison period."""

    baseline_start: datetime
    baseline_end: datetime
    recent_start: datetime
    recent_end: datetime


@dataclass(frozen=True)
class TrendAnalysis:
    """Trend candidates and whether enough stored history was available."""

    history_available: bool
    candidates: pd.DataFrame


def build_trend_windows(now: datetime) -> TrendWindows:
    """Build UTC comparison windows ending at the current complete minute.

    Both ranges include their start and exclude their end. ``now`` must include
    a timezone so the result does not depend on the machine's local timezone.
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")

    now_utc = now.astimezone(UTC)
    recent_end = now_utc.replace(second=0, microsecond=0)
    recent_start = recent_end - timedelta(minutes=RECENT_WINDOW_MINUTES)
    baseline_end = recent_start
    baseline_start = baseline_end - timedelta(minutes=BASELINE_WINDOW_MINUTES)

    return TrendWindows(
        baseline_start=baseline_start,
        baseline_end=baseline_end,
        recent_start=recent_start,
        recent_end=recent_end,
    )


def count_page_changes(
    gold: pd.DataFrame,
    windows: TrendWindows,
) -> pd.DataFrame:
    """Count each page's changes in the baseline and recent windows."""
    recent_mask = (gold["minute_utc"] >= windows.recent_start) & (
        gold["minute_utc"] < windows.recent_end
    )
    baseline_mask = (gold["minute_utc"] >= windows.baseline_start) & (
        gold["minute_utc"] < windows.baseline_end
    )

    recent_counts = (
        gold.loc[recent_mask]
        .groupby(PAGE_KEYS, dropna=False)["changes"]
        .sum()
        .rename("recent_changes")
    )
    baseline_counts = (
        gold.loc[baseline_mask]
        .groupby(PAGE_KEYS, dropna=False)["changes"]
        .sum()
        .rename("baseline_changes")
    )

    counts = pd.concat([recent_counts, baseline_counts], axis=1).fillna(0)
    counts = counts.astype({"recent_changes": "int64", "baseline_changes": "int64"})
    return counts.reset_index()


def score_page_changes(page_counts: pd.DataFrame) -> pd.DataFrame:
    """Return pages with enough recent volume to qualify as trends or new activity."""
    scored = page_counts.copy()
    scored["baseline_15m_average"] = scored["baseline_changes"] / BASELINE_INTERVALS

    enough_recent_activity = scored["recent_changes"] >= MIN_RECENT_CHANGES
    new_activity = enough_recent_activity & (scored["baseline_changes"] == 0)
    trending = (
        enough_recent_activity
        & (scored["baseline_changes"] > 0)
        & (
            scored["recent_changes"]
            >= scored["baseline_15m_average"] * TREND_MULTIPLIER
        )
    )

    candidates = scored.loc[new_activity | trending].copy()
    candidates["trend_label"] = "Trending"
    candidates.loc[new_activity, "trend_label"] = "New activity"

    # A multiplier has no meaning when the baseline is zero.
    candidates["rate_multiple"] = (
        candidates["recent_changes"] / candidates["baseline_15m_average"]
    )
    candidates.loc[new_activity, "rate_multiple"] = float("nan")

    # Stable single-column sorts preserve deterministic tie ordering while
    # keeping each pandas call compatible with the project's type stubs.
    return (
        candidates.sort_values(by="title", kind="stable")
        .sort_values(by="namespace", kind="stable")
        .sort_values(by="wiki", kind="stable")
        .sort_values(by="recent_changes", ascending=False, kind="stable")
    )


def has_baseline_history(
    gold: pd.DataFrame,
    windows: TrendWindows,
) -> bool:
    """Return whether Gold reaches back to the baseline window's start.

    This checks the stored time span only. It cannot detect capture gaps.
    """
    if gold.empty:
        return False

    first_minute = gold["minute_utc"].min()
    if not isinstance(first_minute, pd.Timestamp):
        return False

    return first_minute.to_pydatetime() <= windows.baseline_start


def analyze_trending_pages(
    gold: pd.DataFrame,
    windows: TrendWindows,
) -> TrendAnalysis:
    """Score pages only when Gold reaches back through the baseline window."""
    if not has_baseline_history(gold, windows):
        empty_candidates = pd.DataFrame(columns=pd.Index(TREND_RESULT_COLUMNS))
        return TrendAnalysis(
            history_available=False,
            candidates=empty_candidates,
        )

    page_counts = count_page_changes(gold, windows)
    candidates = score_page_changes(page_counts)
    return TrendAnalysis(history_available=True, candidates=candidates)
