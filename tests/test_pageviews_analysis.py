"""Tests for joining daily pageviews with captured Gold activity."""

from datetime import UTC, date, datetime, timedelta, timezone

from pageviews_analysis import (
    GoldActivity,
    compare_pageviews_to_gold,
    normalize_page_title,
)
from pageviews_snapshot import PageviewRecord


def test_normalize_page_title_matches_spaces_and_underscores() -> None:
    assert normalize_page_title("  Artificial_intelligence ") == (
        "artificial intelligence"
    )


def test_compare_pageviews_to_gold_aggregates_by_wiki_title_and_utc_day() -> None:
    pageviews = [
        PageviewRecord(
            "amsterdam", "enwiki", "Amsterdam", date(2026, 12, 1), 120
        ),
        PageviewRecord(
            "amsterdam", "nlwiki", "Amsterdam", date(2026, 12, 1), 220
        ),
        PageviewRecord("amsterdam", "enwiki", "Amsterdam", date(2026, 12, 2), 90),
        PageviewRecord("amsterdam", "enwiki", "Amsterdam", date(2026, 12, 3), 75),
    ]
    gold_rows = [
        GoldActivity(
            datetime(2026, 12, 1, 0, 5, tzinfo=UTC),
            "enwiki",
            0,
            "Amsterdam",
            2,
        ),
        GoldActivity(
            datetime(2026, 12, 2, 1, 0, tzinfo=timezone(timedelta(hours=2))),
            "enwiki",
            0,
            "Amsterdam",
            3,
        ),
        GoldActivity(
            datetime(2026, 12, 1, 2, 0, tzinfo=UTC),
            "nlwiki",
            0,
            "Amsterdam",
            7,
        ),
        GoldActivity(
            datetime(2026, 12, 1, 3, 0, tzinfo=UTC),
            "enwiki",
            1,
            "Amsterdam",
            99,
        ),
        GoldActivity(
            datetime(2026, 12, 2, 3, 0, tzinfo=UTC),
            "enwiki",
            1,
            "Other page",
            4,
        ),
    ]

    result = compare_pageviews_to_gold(
        pageviews,
        gold_rows,
        coverage_start=datetime(2026, 12, 1, 0, 5, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 2, 3, 0, tzinfo=UTC),
    )

    assert [
        (row.wiki, row.pageview_date, row.views, row.captured_changes)
        for row in result
    ] == [
        ("enwiki", date(2026, 12, 1), 120, 5),
        ("enwiki", date(2026, 12, 2), 90, 0),
        ("enwiki", date(2026, 12, 3), 75, None),
        ("nlwiki", date(2026, 12, 1), 220, 7),
    ]


def test_compare_pageviews_to_gold_marks_all_edits_unavailable_without_coverage() -> None:
    pageviews = [
        PageviewRecord(
            "amsterdam", "enwiki", "Amsterdam", date(2026, 12, 1), 120
        )
    ]

    result = compare_pageviews_to_gold(pageviews, [], None, None)

    assert len(result) == 1
    assert result[0].captured_changes is None
