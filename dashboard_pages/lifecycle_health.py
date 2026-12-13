"""Calculate lifecycle freshness signals without contacting external systems."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

SignalState = Literal["available", "unavailable", "invalid"]

# A local display threshold, not a promise about Wikimedia or Spark availability.
DEFAULT_STALE_AFTER = timedelta(minutes=15)


@dataclass(frozen=True)
class TimeSignal:
    """A UTC timestamp, its age, and whether it exceeds the local threshold."""

    state: SignalState
    timestamp: datetime | None = None
    age_seconds: float | None = None
    stale: bool | None = None


@dataclass(frozen=True)
class LifecycleHealth:
    """Snapshot of independent freshness and retained-offset indicators."""

    batch: TimeSignal
    newest_event: TimeSignal
    batch_id: int | None
    offset_state: SignalState
    estimated_backlog: int | None
    offsets_passed_retention: int | None


def _time_signal(value: object, now: datetime, stale_after: timedelta) -> TimeSignal:
    """Parse an aware timestamp and reject malformed, naive, or future values."""
    if value is None:
        return TimeSignal("unavailable")
    try:
        if isinstance(value, str):
            timestamp = datetime.fromisoformat(value)
        elif isinstance(value, datetime):
            timestamp = value
        else:
            return TimeSignal("invalid")
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            return TimeSignal("invalid")
        timestamp = timestamp.astimezone(UTC)
        age_seconds = (now - timestamp).total_seconds()
        if age_seconds < 0 or age_seconds != age_seconds:
            return TimeSignal("invalid")
    except (ValueError, OverflowError, TypeError):
        return TimeSignal("invalid")
    return TimeSignal("available", timestamp, age_seconds, age_seconds > stale_after.total_seconds())


def calculate_lifecycle_health(
    progress: dict[str, object] | None,
    newest_event_time: object,
    offset_counts: tuple[int, int] | None,
    *,
    topic: str,
    now: datetime,
    stale_after: timedelta = DEFAULT_STALE_AFTER,
) -> LifecycleHealth:
    """Calculate indicators from saved progress and optional Kafka offsets.

    ``now`` must be timezone aware. An old nonempty batch or source event is
    only a freshness signal: neither establishes failure nor complete capture.
    Offset counts are accepted only for a progress snapshot matching ``topic``.
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone aware")
    if stale_after < timedelta(0):
        raise ValueError("stale_after must not be negative")
    now = now.astimezone(UTC)

    batch_id = None
    if progress is None:
        batch = TimeSignal("unavailable")
    elif progress.get("topic") != topic:
        batch = TimeSignal("invalid")
    else:
        batch = _time_signal(progress.get("last_batch_at"), now, stale_after)
        value = progress.get("last_successful_batch_id")
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            batch_id = value

    offset_state: SignalState = "unavailable"
    backlog = passed_retention = None
    if progress is not None and progress.get("topic") != topic:
        offset_state = "invalid"
    elif offset_counts is not None:
        if (
            progress is not None
            and len(offset_counts) == 2
            and all(isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in offset_counts)
        ):
            offset_state = "available"
            backlog, passed_retention = offset_counts
        else:
            offset_state = "invalid"

    return LifecycleHealth(
        batch=batch,
        newest_event=_time_signal(newest_event_time, now, stale_after),
        batch_id=batch_id,
        offset_state=offset_state,
        estimated_backlog=backlog,
        offsets_passed_retention=passed_retention,
    )
