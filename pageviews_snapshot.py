"""Read and validate the small local pageviews snapshot without HTTP imports."""

import json
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

SNAPSHOT_SOURCE = "wikimedia_pageviews"


@dataclass(frozen=True)
class PageviewRecord:
    """One subject's pageview count for one wiki and UTC day."""

    subject_key: str
    wiki: str
    title: str
    pageview_date: date
    views: int


@dataclass(frozen=True)
class PageviewsSnapshot:
    """Snapshot metadata and its one-row-per-subject/wiki/day records."""

    fetched_at: datetime
    start_date: date
    end_date: date
    records: tuple[PageviewRecord, ...]


def load_pageviews_snapshot(path: Path) -> PageviewsSnapshot:
    """Load a snapshot and validate its metadata, schema, and record grain.

    Raises:
        OSError: If the snapshot file cannot be read.
        TypeError: If JSON fields have unexpected types.
        ValueError: If metadata, dates, counts, or record keys are invalid.
    """
    payload: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise TypeError("Pageviews snapshot must contain a JSON object")

    if payload.get("source") != SNAPSHOT_SOURCE:
        raise ValueError(f"Pageviews snapshot source must be {SNAPSHOT_SOURCE!r}")

    fetched_at_value = payload.get("fetched_at")
    if not isinstance(fetched_at_value, str):
        raise TypeError("Pageviews snapshot needs a fetched_at timestamp string")

    try:
        fetched_at = datetime.fromisoformat(fetched_at_value)
    except ValueError as exc:
        raise ValueError(
            "Pageviews snapshot has an invalid fetched_at timestamp"
        ) from exc

    if fetched_at.tzinfo is None or fetched_at.utcoffset() is None:
        raise ValueError("Pageviews snapshot fetched_at must include a timezone")

    start_date = _parse_date(payload.get("start_date"), "start_date")
    end_date = _parse_date(payload.get("end_date"), "end_date")
    if start_date > end_date:
        raise ValueError("Pageviews snapshot start_date must be on or before end_date")

    raw_records = payload.get("records")
    if not isinstance(raw_records, list):
        raise TypeError("Pageviews snapshot records must be a list")

    records: list[PageviewRecord] = []
    seen_keys: set[tuple[str, str, date]] = set()
    for index, raw_record in enumerate(raw_records):
        record = _parse_record(raw_record, index, start_date, end_date)
        record_key = (record.subject_key, record.wiki, record.pageview_date)
        if record_key in seen_keys:
            raise ValueError(
                "Duplicate pageviews snapshot key "
                f"subject={record.subject_key!r}, wiki={record.wiki!r}, "
                f"date={record.pageview_date}"
            )
        seen_keys.add(record_key)
        records.append(record)

    return PageviewsSnapshot(fetched_at, start_date, end_date, tuple(records))


def _parse_date(value: object, field_name: str) -> date:
    """Parse one ISO date value and identify which field failed validation."""
    if not isinstance(value, str):
        raise TypeError(f"Pageviews snapshot {field_name} must be a date string")

    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Pageviews snapshot has an invalid {field_name}") from exc


def _parse_record(
    value: object,
    index: int,
    start_date: date,
    end_date: date,
) -> PageviewRecord:
    """Validate one snapshot row and enforce the declared date coverage."""
    if not isinstance(value, dict):
        raise TypeError(f"Pageviews snapshot record {index} must be an object")

    subject_key = value.get("subject_key")
    wiki = value.get("wiki")
    title = value.get("title")
    if not isinstance(subject_key, str) or not subject_key.strip():
        raise ValueError(f"Pageviews snapshot record {index} has no subject_key")

    if not isinstance(wiki, str) or not wiki.strip():
        raise ValueError(f"Pageviews snapshot record {index} has no wiki")

    if not isinstance(title, str) or not title.strip():
        raise ValueError(f"Pageviews snapshot record {index} has no title")

    pageview_date = _parse_date(value.get("pageview_date"), "pageview_date")
    if not start_date <= pageview_date <= end_date:
        raise ValueError(
            f"Pageviews snapshot record {index} date is outside its declared range"
        )

    views = value.get("views")
    if not isinstance(views, int) or isinstance(views, bool) or views < 0:
        raise ValueError(
            f"Pageviews snapshot record {index} has an invalid views count"
        )

    return PageviewRecord(
        subject_key.strip(),
        wiki.strip(),
        title.strip(),
        pageview_date,
        views,
    )
