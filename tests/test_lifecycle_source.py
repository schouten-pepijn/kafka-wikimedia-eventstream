"""Check which lifecycle sources the dashboard offers in each mode."""

import pandas as pd
from streamlit.testing.v1 import AppTest

from dashboard_pages import lifecycle_view


def test_live_uses_kafka_without_loading_sample(monkeypatch) -> None:
    """Live mode never offers or reads the saved Action API sample."""
    monkeypatch.setattr(lifecycle_view, "MODE", "live")
    monkeypatch.setattr(
        lifecycle_view,
        "read_gold",
        lambda: pd.DataFrame(columns=pd.Index(["minute_utc", "wiki", "namespace", "title", "changes"])),
    )
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_silver", pd.DataFrame)
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_progress", lambda: None)

    def unexpected_sample() -> None:
        raise AssertionError("Live mode must not load the sample")

    monkeypatch.setattr(lifecycle_view, "read_lifecycle_snapshot", unexpected_sample)
    app = AppTest.from_string(
        "from dashboard_pages.lifecycle_view import render_lifecycle_page\n"
        "render_lifecycle_page()"
    ).run()

    assert not app.exception
    assert not app.radio
    assert any("No Kafka lifecycle Silver rows" in item.value for item in app.info)


def test_demo_offers_and_labels_action_api_sample(monkeypatch) -> None:
    """Demo mode can display a clearly labelled bounded Action API sample."""
    monkeypatch.setattr(lifecycle_view, "MODE", "demo")
    monkeypatch.setattr(
        lifecycle_view,
        "read_gold",
        lambda: pd.DataFrame(columns=pd.Index(["minute_utc", "wiki", "namespace", "title", "changes"])),
    )
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_silver", pd.DataFrame)
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_progress", lambda: None)
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_snapshot", lambda: {
        "window_start": "2026-12-11T00:00:00Z",
        "window_end": "2026-12-12T00:00:00Z",
        "fetched_at": "2026-12-12T00:00:00Z",
        "sample_limit_per_request": 5,
        "normalized_events": [{
            "wiki": "enwiki", "namespace": 0, "title": "Example",
            "event_time": "2026-12-11T10:00:00Z", "action": "protect",
            "target_title": None,
        }],
    })
    app = AppTest.from_string(
        "from dashboard_pages.lifecycle_view import render_lifecycle_page\n"
        "render_lifecycle_page()"
    ).run()
    assert app.radio[0].options == ["Kafka Silver", "Action API sample"]

    app.radio[0].set_value("Action API sample").run()

    assert not app.exception
    assert any("Action API sample window" in item.value for item in app.caption)
