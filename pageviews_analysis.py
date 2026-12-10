"""Join watchlist pageviews to captured article changes by UTC day."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime

from pageviews_snapshot import PageviewRecord


@dataclass(frozen=True)
class GoldActivity:
    """One grouped Gold activity row before daily aggregation."""

    minute_utc: datetime
    wiki: str
    namespace: int
    title: str
    changes: int


@dataclass(frozen=True)
class DailyPageviewComparison:
    """One watchlist page's views and captured changes for one UTC day."""

    subject_key: str
    wiki: str
    title: str
    pageview_date: date
    views: int
    captured_changes: int | None


def normalize_page_title(title: str) -> str:
    """Normalize title spaces and case for matching equivalent page titles."""
    return " ".join(title.replace("_", " ").split()).casefold()


def compare_pageviews_to_gold(
    pageviews: Iterable[PageviewRecord],
    gold_rows: Iterable[GoldActivity],
    coverage_start: datetime | None,
    coverage_end: datetime | None,
) -> list[DailyPageviewComparison]:
    """Aggregate article changes by UTC day and attach counts to pageviews.

    Only namespace 0 Gold rows contribute changes. Within the Gold date
    coverage, pageview rows without a matching Gold group receive zero captured
    changes. Dates outside that coverage receive ``None`` because absence of a
    Gold row cannot prove that the pipeline was running.
    """
    if (coverage_start is None) != (coverage_end is None):
        raise ValueError("Gold coverage needs both a start and end timestamp")
    if coverage_start is not None and coverage_end is not None:
        if coverage_start.tzinfo is None or coverage_start.utcoffset() is None:
            raise ValueError("Gold coverage timestamps must include a timezone")
        if coverage_end.tzinfo is None or coverage_end.utcoffset() is None:
            raise ValueError("Gold coverage timestamps must include a timezone")
        coverage_start_date = coverage_start.astimezone(UTC).date()
        coverage_end_date = coverage_end.astimezone(UTC).date()
        if coverage_start_date > coverage_end_date:
            raise ValueError("Gold coverage start must be on or before its end")
    else:
        coverage_start_date = None
        coverage_end_date = None

    changes_by_key: dict[tuple[str, str, date], int] = {}
    for row in gold_rows:
        if row.namespace != 0:
            continue

        if row.minute_utc.tzinfo is None or row.minute_utc.utcoffset() is None:
            raise ValueError("Gold minute_utc values must include a timezone")

        if row.changes < 0:
            raise ValueError("Gold changes counts must not be negative")

        key = (
            row.wiki,
            normalize_page_title(row.title),
            row.minute_utc.astimezone(UTC).date(),
        )
        changes_by_key[key] = changes_by_key.get(key, 0) + row.changes

    results: list[DailyPageviewComparison] = []
    for record in pageviews:
        key = (
            record.wiki,
            normalize_page_title(record.title),
            record.pageview_date,
        )
        has_coverage = (
            coverage_start_date is not None
            and coverage_end_date is not None
            and coverage_start_date <= record.pageview_date <= coverage_end_date
        )
        captured_changes = (
            changes_by_key.get(key, 0) if has_coverage else None
        )
        results.append(
            DailyPageviewComparison(
                subject_key=record.subject_key,
                wiki=record.wiki,
                title=record.title,
                pageview_date=record.pageview_date,
                views=record.views,
                captured_changes=captured_changes,
            )
        )

    return sorted(
        results,
        key=lambda row: (row.subject_key, row.wiki, row.pageview_date),
    )
