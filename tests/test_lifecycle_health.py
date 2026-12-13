"""Exercise lifecycle health calculations with a fixed clock."""

from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from dashboard_pages.lifecycle_health import calculate_lifecycle_health

NOW = datetime(2026, 12, 13, 12, tzinfo=UTC)
TOPIC = "wikipedia.lifecycle.demo"


def test_health_reports_freshness_and_retention() -> None:
    result = calculate_lifecycle_health(
        {"topic": TOPIC, "last_batch_at": "2026-12-13T11:45:00Z", "last_successful_batch_id": 4},
        datetime(2026, 12, 13, 11, 44, tzinfo=UTC),
        (12, 2), topic=TOPIC, now=NOW,
    )
    assert result.batch.state == "available"
    assert result.batch.age_seconds == 900
    assert result.batch.stale is False
    assert result.newest_event.stale is True
    assert result.batch_id == 4
    assert (result.offset_state, result.estimated_backlog, result.offsets_passed_retention) == ("available", 12, 2)


@pytest.mark.parametrize("value", ["invalid", "2026-12-13T11:00:00", "2026-12-13T12:00:01Z", pd.NaT])
def test_invalid_event_timestamps_are_not_reported_as_fresh(value: object) -> None:
    result = calculate_lifecycle_health(None, value, None, topic=TOPIC, now=NOW)
    assert result.newest_event.state == "invalid"
    assert result.newest_event.age_seconds is None
    assert result.batch.state == "unavailable"
    assert result.offset_state == "unavailable"


def test_mismatched_progress_does_not_supply_batch_or_offsets() -> None:
    result = calculate_lifecycle_health(
        {"topic": "other", "last_batch_at": "2026-12-13T11:59:00Z", "last_successful_batch_id": 1},
        None, (0, 0), topic=TOPIC, now=NOW,
    )
    assert result.batch.state == "invalid"
    assert result.batch_id is None
    assert result.offset_state == "invalid"
    assert result.estimated_backlog is None
    assert result.newest_event.state == "unavailable"


@pytest.mark.parametrize("value", ["broken", "2026-12-13T12:01:00Z", "2026-12-13T11:00:00"])
def test_invalid_batch_timestamps_are_reported_as_invalid(value: str) -> None:
    result = calculate_lifecycle_health(
        {"topic": TOPIC, "last_batch_at": value}, None, None, topic=TOPIC, now=NOW
    )
    assert result.batch.state == "invalid"
    assert result.batch.age_seconds is None
    assert result.offset_state == "unavailable"


@pytest.mark.parametrize("counts", [(-1, 0), (True, 0), (0, -1)])
def test_invalid_offsets_are_not_zero(counts: tuple[int, int]) -> None:
    result = calculate_lifecycle_health({"topic": TOPIC}, None, counts, topic=TOPIC, now=NOW)
    assert result.offset_state == "invalid"
    assert result.estimated_backlog is None


def test_configuration_rejects_naive_clock_and_negative_threshold() -> None:
    with pytest.raises(ValueError, match="timezone aware"):
        calculate_lifecycle_health(None, None, None, topic=TOPIC, now=datetime(2026, 1, 1))
    with pytest.raises(ValueError, match="must not be negative"):
        calculate_lifecycle_health(None, None, None, topic=TOPIC, now=NOW, stale_after=timedelta(seconds=-1))
