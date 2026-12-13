import json
from datetime import UTC, datetime

import dashboard_data
import pandas as pd
import pytest
from deltalake import write_deltalake


@pytest.mark.parametrize("content", ["not-json", "[]"])
def test_invalid_lifecycle_progress_is_unavailable(tmp_path, monkeypatch, content) -> None:
    """Malformed progress must not prevent the rest of the dashboard loading."""
    mode_root = tmp_path / "live"
    progress_path = mode_root / "lifecycle" / "progress.json"
    progress_path.parent.mkdir(parents=True)
    progress_path.write_text(content, encoding="utf-8")
    monkeypatch.setattr(dashboard_data, "ROOT", mode_root)
    dashboard_data.read_lifecycle_progress.clear()
    try:
        assert dashboard_data.read_lifecycle_progress() is None
    finally:
        dashboard_data.read_lifecycle_progress.clear()


def test_read_lifecycle_snapshot_loads_newest_sample(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(dashboard_data, "ROOT", tmp_path / "live")
    dashboard_data.read_lifecycle_snapshot.clear()

    lifecycle_dir = tmp_path / "lifecycle"
    lifecycle_dir.mkdir()

    older = {
        "wiki": "enwiki",
        "normalized_events": [{"event_id": "enwiki:log:1"}],
    }
    newer = {
        "wiki": "enwiki",
        "normalized_events": [{"event_id": "enwiki:log:2"}],
    }
    (lifecycle_dir / "sample-20261211T220000000000Z.json").write_text(
        json.dumps(older),
        encoding="utf-8",
    )
    (lifecycle_dir / "sample-20261211T230000000000Z.json").write_text(
        json.dumps(newer),
        encoding="utf-8",
    )

    snapshot = dashboard_data.read_lifecycle_snapshot()

    assert snapshot is not None
    assert snapshot["normalized_events"] == [{"event_id": "enwiki:log:2"}]

    dashboard_data.read_lifecycle_snapshot.clear()


def test_read_lifecycle_snapshot_returns_none_when_no_samples_exist(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(dashboard_data, "ROOT", tmp_path / "live")
    dashboard_data.read_lifecycle_snapshot.clear()

    assert dashboard_data.read_lifecycle_snapshot() is None

    dashboard_data.read_lifecycle_snapshot.clear()


def test_read_lifecycle_silver_returns_empty_frame_before_first_write(
    tmp_path,
    monkeypatch,
) -> None:
    """The lifecycle dashboard can start before Spark creates Silver."""
    monkeypatch.setattr(dashboard_data, "ROOT", tmp_path / "live")
    dashboard_data.read_lifecycle_silver.clear()

    events = dashboard_data.read_lifecycle_silver()

    assert events.empty
    assert "log_action" in events.columns
    assert "event_time" in events.columns

    dashboard_data.read_lifecycle_silver.clear()


def test_read_lifecycle_silver_reads_mode_specific_delta_table(
    tmp_path,
    monkeypatch,
) -> None:
    """Read normalized lifecycle rows and make event timestamps UTC-aware."""
    mode_root = tmp_path / "data" / "demo"
    silver_path = mode_root / "lifecycle" / "silver"
    silver_path.parent.mkdir(parents=True)
    write_deltalake(
        str(silver_path),
        pd.DataFrame(
            [
                {
                    "source_event_id": "stream-event-1",
                    "log_id": 900001,
                    "event_time": datetime(2026, 12, 12, 10, tzinfo=UTC),
                    "wiki": "enwiki",
                    "namespace": 0,
                    "title": "Lifecycle demo page",
                    "log_type": "move",
                    "log_action": "move",
                    "target_title": "Lifecycle demo new title",
                    "topic": "wikipedia.lifecycle.demo",
                    "partition": 0,
                    "offset": 4,
                }
            ]
        ),
    )
    monkeypatch.setattr(dashboard_data, "ROOT", mode_root)
    dashboard_data.read_lifecycle_silver.clear()

    events = dashboard_data.read_lifecycle_silver()

    assert len(events) == 1
    assert events.loc[0, "wiki"] == "enwiki"
    assert events.loc[0, "log_action"] == "move"
    assert events.loc[0, "target_title"] == "Lifecycle demo new title"
    assert events.loc[0, "event_time"] == pd.Timestamp(
        "2026-12-12T10:00:00Z"
    )
    assert events["event_time"].dt.tz is not None

    dashboard_data.read_lifecycle_silver.clear()
