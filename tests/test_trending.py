from datetime import UTC, datetime, timedelta, timezone

import pytest

from dashboard_pages.trending import build_trend_windows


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
