"""Check dashboard filtering and saved pipeline history handling."""

import pandas as pd

import dashboard_data
from dashboard_pages.activity import ActivitySelection, filter_gold
from dashboard_pages.page_explorer import filter_silver
from dashboard_pages.pipeline_health import batch_history_frames


def test_gold_and_silver_use_same_minute_boundary(monkeypatch):
    now = pd.Timestamp("2026-12-11T12:34:30Z")
    class FixedTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            return now

    monkeypatch.setattr("dashboard_pages.activity.pd.Timestamp", FixedTimestamp)
    gold = pd.DataFrame({"wiki": ["enwiki", "enwiki"], "namespace": [0, 0], "minute_utc": pd.to_datetime(["2026-12-11T11:33:00Z", "2026-12-11T11:34:00Z"])})
    silver = pd.DataFrame({"wiki": ["enwiki", "enwiki"], "namespace": [0, 0], "event_time": pd.to_datetime(["2026-12-11T11:33:59Z", "2026-12-11T11:34:01Z"])})
    selected, cutoff = filter_gold(gold, "Articles", "enwiki", "Last hour")
    choice = ActivitySelection("Articles", "enwiki", "Last hour", cutoff, selected)
    selected_silver = filter_silver(silver, choice)
    assert cutoff == pd.Timestamp("2026-12-11T11:34:00Z")
    assert len(selected) == 1
    assert selected_silver is not None and len(selected_silver) == 1


def test_history_handles_missing_and_invalid_records():
    history, delays = batch_history_frames({"recent_batches": [None, {"batch_id": 2, "recorded_at": "2026-12-11T12:00:00Z", "kafka_offsets": {"0": {"estimated_backlog": 3}}}]})
    assert history["batch_id"].tolist() == [2]
    assert history["estimated_backlog"].tolist() == [3]
    assert delays.empty


def test_missing_dashboard_data_is_reported_as_empty(monkeypatch):
    monkeypatch.setattr("pathlib.Path.is_dir", lambda self: False)
    monkeypatch.setattr(dashboard_data, "read_json", lambda path, default: default)
    dashboard_data.read_gold.clear()
    dashboard_data.read_silver.clear()
    try:
        assert dashboard_data.read_gold().empty
        assert dashboard_data.read_silver().empty
        assert dashboard_data.read_progress() is None
    finally:
        dashboard_data.read_gold.clear()
        dashboard_data.read_silver.clear()
