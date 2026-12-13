"""Convert saved Spark batch history into tables for dashboard charts."""

import math

import pandas as pd

BATCH_STAGE_NAMES = (
    "bronze_count",
    "bronze_write",
    "normalize_count",
    "silver_write",
    "gold_aggregation",
    "gold_write",
)


def nonnegative_number(value: object) -> float | None:
    """Return a finite, nonnegative JSON number as a float, if valid."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None

    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) and number >= 0 else None


def nonnegative_count(value: object) -> int | None:
    """Return a nonnegative integer count, rejecting booleans and fractions."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def batch_history_frames(
    progress: dict[str, object] | None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Turn saved batch JSON into chart rows and per-partition delay rows.

    Older snapshots may have no ``recent_batches`` field, and older history
    entries may not contain the new delay metrics. Those entries still provide
    backlog and stage timing data when available; missing fields remain null.
    """
    history_columns = [
        "batch_id",
        "recorded_at",
        "estimated_backlog",
        "event_p50_seconds",
        "event_p95_seconds",
        "event_sample_count",
        "event_eligible_records",
        "event_missing_or_invalid_count",
        "event_negative_count",
        "has_delay_metrics",
        *[f"{stage}_seconds" for stage in BATCH_STAGE_NAMES],
    ]
    bronze_delay_columns = [
        "batch_id",
        "recorded_at",
        "partition",
        "p50_seconds",
        "p95_seconds",
        "sample_count",
        "eligible_records",
        "missing_or_invalid_count",
        "negative_count",
    ]
    empty_history = pd.DataFrame(columns=history_columns)
    empty_bronze_delays = pd.DataFrame(columns=bronze_delay_columns)

    raw_batches = progress.get("recent_batches") if progress is not None else None
    if not isinstance(raw_batches, list):
        return empty_history, empty_bronze_delays

    history_rows: list[dict[str, object]] = []
    bronze_delay_rows: list[dict[str, object]] = []

    for batch in raw_batches:
        if not isinstance(batch, dict):
            continue

        batch_id = nonnegative_count(batch.get("batch_id"))
        raw_recorded_at = batch.get("recorded_at")
        if not isinstance(raw_recorded_at, str):
            continue
        recorded_at = pd.to_datetime(
            raw_recorded_at,
            utc=True,
            errors="coerce",
        )
        if batch_id is None or pd.isna(recorded_at):
            continue

        # Sum partition backlogs only when every partition has a valid value.
        kafka_offsets = batch.get("kafka_offsets")
        backlog_values: list[int] = []
        backlog_is_complete = isinstance(kafka_offsets, dict) and bool(kafka_offsets)
        if isinstance(kafka_offsets, dict):
            for offset_data in kafka_offsets.values():
                backlog = (
                    nonnegative_count(offset_data.get("estimated_backlog"))
                    if isinstance(offset_data, dict)
                    else None
                )
                if backlog is None:
                    backlog_is_complete = False
                else:
                    backlog_values.append(backlog)

        delay_metrics = batch.get("delay_metrics")
        event_delay = (
            delay_metrics.get("event_to_received")
            if isinstance(delay_metrics, dict)
            else None
        )
        if not isinstance(event_delay, dict):
            event_delay = {}

        stage_seconds = batch.get("stage_seconds")
        if not isinstance(stage_seconds, dict):
            stage_seconds = {}

        history_row: dict[str, object] = {
            "batch_id": batch_id,
            "recorded_at": recorded_at,
            "estimated_backlog": (
                sum(backlog_values) if backlog_is_complete else None
            ),
            "event_p50_seconds": nonnegative_number(
                event_delay.get("p50_seconds")
            ),
            "event_p95_seconds": nonnegative_number(
                event_delay.get("p95_seconds")
            ),
            "event_sample_count": nonnegative_count(
                event_delay.get("sample_count")
            ),
            "event_eligible_records": nonnegative_count(
                event_delay.get("eligible_records")
            ),
            "event_missing_or_invalid_count": nonnegative_count(
                event_delay.get("missing_or_invalid_count")
            ),
            "event_negative_count": nonnegative_count(
                event_delay.get("negative_count")
            ),
            "has_delay_metrics": bool(event_delay),
        }
        for stage in BATCH_STAGE_NAMES:
            history_row[f"{stage}_seconds"] = nonnegative_number(
                stage_seconds.get(stage)
            )
        history_rows.append(history_row)

        bronze_delays = (
            delay_metrics.get("received_to_bronze_by_partition")
            if isinstance(delay_metrics, dict)
            else None
        )
        if not isinstance(bronze_delays, dict):
            continue

        for partition, delay in bronze_delays.items():
            if not isinstance(partition, str) or not isinstance(delay, dict):
                continue
            bronze_delay_rows.append(
                {
                    "batch_id": batch_id,
                    "recorded_at": recorded_at,
                    "partition": partition,
                    "p50_seconds": nonnegative_number(delay.get("p50_seconds")),
                    "p95_seconds": nonnegative_number(delay.get("p95_seconds")),
                    "sample_count": nonnegative_count(delay.get("sample_count")),
                    "eligible_records": nonnegative_count(
                        delay.get("eligible_records")
                    ),
                    "missing_or_invalid_count": nonnegative_count(
                        delay.get("missing_or_invalid_count")
                    ),
                    "negative_count": nonnegative_count(delay.get("negative_count")),
                }
            )

    history = pd.DataFrame.from_records(history_rows, columns=history_columns)
    bronze_delays = pd.DataFrame.from_records(
        bronze_delay_rows,
        columns=bronze_delay_columns,
    )
    for column in (
        "batch_id",
        "estimated_backlog",
        "event_sample_count",
        "event_eligible_records",
        "event_missing_or_invalid_count",
        "event_negative_count",
    ):
        history[column] = pd.to_numeric(history[column], errors="coerce").astype(
            "Int64"
        )
    for column in (
        "batch_id",
        "sample_count",
        "eligible_records",
        "missing_or_invalid_count",
        "negative_count",
    ):
        bronze_delays[column] = pd.to_numeric(
            bronze_delays[column],
            errors="coerce",
        ).astype("Int64")
    if not history.empty:
        history = history.sort_values(by="batch_id", kind="stable").sort_values(
            by="recorded_at",
            kind="stable",
        )
    if not bronze_delays.empty:
        bronze_delays = bronze_delays.sort_values(
            by="batch_id",
            kind="stable",
        ).sort_values(by="recorded_at", kind="stable")
    return history, bronze_delays
