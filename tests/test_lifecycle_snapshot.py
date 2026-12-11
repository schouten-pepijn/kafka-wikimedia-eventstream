import json

import dashboard_data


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
