"""Tests for the standard-library pageviews snapshot reader."""

import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from pageviews_snapshot import PageviewRecord, load_pageviews_snapshot


def test_load_pageviews_snapshot_parses_metadata_and_records(monkeypatch) -> None:
    payload = {
        "source": "wikimedia_pageviews",
        "fetched_at": "2026-12-10T00:01:53.689383+00:00",
        "start_date": "2026-11-07",
        "end_date": "2026-12-06",
        "records": [
            {
                "subject_key": "amsterdam",
                "wiki": "enwiki",
                "title": "Amsterdam",
                "pageview_date": "2026-11-07",
                "views": 120,
            }
        ],
    }
    _mock_snapshot_read(monkeypatch, payload)

    snapshot = load_pageviews_snapshot(Path("snapshot.json"))

    assert snapshot.fetched_at == datetime(
        2026, 12, 10, 0, 1, 53, 689383, tzinfo=timezone.utc
    )
    assert snapshot.start_date == date(2026, 11, 7)
    assert snapshot.end_date == date(2026, 12, 6)
    assert snapshot.records == (
        PageviewRecord(
            "amsterdam",
            "enwiki",
            "Amsterdam",
            date(2026, 11, 7),
            120,
        ),
    )


def test_load_pageviews_snapshot_rejects_duplicate_grain(monkeypatch) -> None:
    record = {
        "subject_key": "amsterdam",
        "wiki": "enwiki",
        "title": "Amsterdam",
        "pageview_date": "2026-12-01",
        "views": 120,
    }
    payload = _valid_snapshot([record, record])
    _mock_snapshot_read(monkeypatch, payload)

    with pytest.raises(ValueError, match="Duplicate pageviews snapshot key"):
        load_pageviews_snapshot(Path("snapshot.json"))


def test_load_pageviews_snapshot_rejects_record_outside_declared_range(
    monkeypatch,
) -> None:
    record = {
        "subject_key": "amsterdam",
        "wiki": "enwiki",
        "title": "Amsterdam",
        "pageview_date": "2026-11-30",
        "views": 120,
    }
    _mock_snapshot_read(monkeypatch, _valid_snapshot([record]))

    with pytest.raises(ValueError, match="outside its declared range"):
        load_pageviews_snapshot(Path("snapshot.json"))


def test_load_pageviews_snapshot_rejects_boolean_views_count(monkeypatch) -> None:
    record = {
        "subject_key": "amsterdam",
        "wiki": "enwiki",
        "title": "Amsterdam",
        "pageview_date": "2026-12-01",
        "views": True,
    }
    _mock_snapshot_read(monkeypatch, _valid_snapshot([record]))

    with pytest.raises(ValueError, match="invalid views count"):
        load_pageviews_snapshot(Path("snapshot.json"))


def _mock_snapshot_read(monkeypatch, payload: dict[str, object]) -> None:
    path = Path("snapshot.json")

    def fake_read_text(self: Path, encoding: str | None = None) -> str:
        assert self == path
        assert encoding == "utf-8"
        return json.dumps(payload)

    monkeypatch.setattr(Path, "read_text", fake_read_text)


def _valid_snapshot(records: list[dict[str, object]]) -> dict[str, object]:
    return {
        "source": "wikimedia_pageviews",
        "fetched_at": "2026-12-10T00:01:53.689383+00:00",
        "start_date": "2026-12-01",
        "end_date": "2026-12-03",
        "records": records,
    }
