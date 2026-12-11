from datetime import UTC, datetime, timedelta, timezone

import pandas as pd
import pytest

from dashboard_pages.trending import (
    TREND_RESULT_COLUMNS,
    analyze_trending_pages,
    build_trend_windows,
    count_page_changes,
    has_baseline_history,
    score_page_changes,
)


def test_build_trend_windows_uses_complete_utc_minutes() -> None:
    windows = build_trend_windows(datetime(2026, 12, 11, 13, 6, 42, tzinfo=UTC))

    assert windows.recent_start == datetime(2026, 12, 11, 12, 51, tzinfo=UTC)
    assert windows.recent_end == datetime(2026, 12, 11, 13, 6, tzinfo=UTC)
    assert windows.baseline_start == datetime(2026, 12, 11, 12, 6, tzinfo=UTC)
    assert windows.baseline_end == windows.recent_start


def test_build_trend_windows_converts_other_timezones_to_utc() -> None:
    local_time = datetime(
        2026,
        12,
        11,
        14,
        6,
        42,
        tzinfo=timezone(timedelta(hours=1)),
    )

    windows = build_trend_windows(local_time)

    assert windows.recent_end == datetime(2026, 12, 11, 13, 6, tzinfo=UTC)


def test_build_trend_windows_rejects_naive_datetime() -> None:
    naive_datetime = datetime(2026, 12, 11, 13, 6, 42, tzinfo=UTC).replace(tzinfo=None)

    with pytest.raises(ValueError, match="timezone"):
        build_trend_windows(naive_datetime)


def test_count_page_changes_uses_boundaries_and_combines_change_types() -> None:
    windows = build_trend_windows(datetime(2026, 12, 11, 13, 6, 42, tzinfo=UTC))
    gold = pd.DataFrame(
        [
            # Included: baseline start.
            ("2026-12-11T12:06:00Z", "edit", 2),
            # Included: just before baseline end.
            ("2026-12-11T12:50:00Z", "edit", 3),
            # Excluded from baseline; included in recent.
            ("2026-12-11T12:51:00Z", "new", 1),
            ("2026-12-11T13:05:00Z", "edit", 2),
            # Excluded: recent end.
            ("2026-12-11T13:06:00Z", "edit", 99),
        ],
        columns=pd.Index(["minute_utc", "change_type", "changes"]),
    )
    gold["minute_utc"] = pd.to_datetime(gold["minute_utc"], utc=True)
    gold["wiki"] = "enwiki"
    gold["namespace"] = 0
    gold["title"] = "Example page"

    result = count_page_changes(gold, windows)

    assert len(result) == 1
    assert result.loc[0, "baseline_changes"] == 5
    assert result.loc[0, "recent_changes"] == 3


def test_score_page_changes_labels_trending_and_new_activity() -> None:
    page_counts = pd.DataFrame(
        [
            ("enwiki", 0, "New page activity", 5, 0),
            ("enwiki", 0, "Trending page", 6, 9),  # 6 vs 3 average: exactly 2x
            ("enwiki", 0, "Below trend threshold", 5, 9),
        ],
        columns=pd.Index(
            [
                "wiki",
                "namespace",
                "title",
                "recent_changes",
                "baseline_changes",
            ]
        ),
    )

    result = score_page_changes(page_counts)

    assert result[["title", "trend_label"]].values.tolist() == [
        ["Trending page", "Trending"],
        ["New page activity", "New activity"],
    ]
    assert result["rate_multiple"].isna().tolist() == [False, True]


def test_has_baseline_history_requires_data_at_or_before_window_start() -> None:
    windows = build_trend_windows(datetime(2026, 12, 11, 13, 6, 42, tzinfo=UTC))
    starts_at_boundary = pd.DataFrame(
        {
            "minute_utc": pd.to_datetime(
                ["2026-12-11T12:06:00Z"],
                utc=True,
            )
        }
    )
    starts_too_late = pd.DataFrame(
        {
            "minute_utc": pd.to_datetime(
                ["2026-12-11T12:07:00Z"],
                utc=True,
            )
        }
    )

    assert has_baseline_history(starts_at_boundary, windows)
    assert not has_baseline_history(starts_too_late, windows)
    assert not has_baseline_history(starts_at_boundary.iloc[0:0], windows)


def test_analyze_trending_pages_returns_candidates_when_history_is_available() -> None:
    windows = build_trend_windows(datetime(2026, 12, 11, 13, 6, tzinfo=UTC))
    gold = pd.DataFrame(
        [
            ("2026-12-11T12:06:00Z", "enwiki", 0, "Example page", 3),
            ("2026-12-11T12:51:00Z", "enwiki", 0, "Example page", 5),
        ],
        columns=pd.Index(["minute_utc", "wiki", "namespace", "title", "changes"]),
    )
    gold["minute_utc"] = pd.to_datetime(gold["minute_utc"], utc=True)

    result = analyze_trending_pages(gold, windows)

    assert result.history_available
    assert result.candidates[["title", "trend_label"]].values.tolist() == [
        ["Example page", "Trending"]
    ]


def test_analyze_trending_pages_suppresses_candidates_without_baseline_history() -> (
    None
):
    windows = build_trend_windows(datetime(2026, 12, 11, 13, 6, tzinfo=UTC))
    gold = pd.DataFrame(
        [("2026-12-11T12:51:00Z", "enwiki", 0, "Example page", 10)],
        columns=pd.Index(["minute_utc", "wiki", "namespace", "title", "changes"]),
    )
    gold["minute_utc"] = pd.to_datetime(gold["minute_utc"], utc=True)

    result = analyze_trending_pages(gold, windows)

    assert not result.history_available
    assert result.candidates.empty
    assert result.candidates.columns.tolist() == list(TREND_RESULT_COLUMNS)
