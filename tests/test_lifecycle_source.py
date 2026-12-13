"""Check which lifecycle sources the dashboard offers in each mode."""

import pandas as pd
from datetime import UTC, date, datetime, timedelta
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
    assert any(item.label == "Last nonempty batch" and item.value == "Unavailable" for item in app.metric)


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
    assert not any(item.label == "Approx. Kafka backlog" for item in app.metric)


def test_kafka_health_reports_old_batch_and_retention(monkeypatch) -> None:
    """Show uncertainty and retention warnings even when Silver is empty."""
    monkeypatch.setattr(lifecycle_view, "MODE", "live")
    monkeypatch.setattr(lifecycle_view, "read_gold", pd.DataFrame)
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_silver", pd.DataFrame)
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_progress", lambda: {
        "topic": lifecycle_view.LIFECYCLE_TOPIC,
        "last_batch_at": (datetime.now(UTC) - timedelta(hours=1)).isoformat(),
        "last_successful_batch_id": 2,
    })
    monkeypatch.setattr(lifecycle_view, "kafka_offset_counts", lambda *args, **kwargs: (3, 2))
    app = AppTest.from_string(
        "from dashboard_pages.lifecycle_view import render_lifecycle_page\n"
        "render_lifecycle_page()"
    ).run()

    assert not app.exception
    assert any(item.label == "Offsets passed retention" and item.value == "2" for item in app.metric)
    assert any("quiet stream" in item.value for item in app.warning)
    assert any("behind Kafka retention" in item.value for item in app.warning)


def test_kafka_unavailable_does_not_display_zero_backlog(monkeypatch) -> None:
    """Keep Kafka metrics unavailable when offset metadata cannot be read."""
    monkeypatch.setattr(lifecycle_view, "MODE", "live")
    monkeypatch.setattr(lifecycle_view, "read_gold", pd.DataFrame)
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_silver", pd.DataFrame)
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_progress", lambda: {
        "topic": lifecycle_view.LIFECYCLE_TOPIC,
        "last_batch_at": "2026-01-01T00:00:00Z",
    })
    monkeypatch.setattr(lifecycle_view, "kafka_offset_counts", lambda *args, **kwargs: None)
    app = AppTest.from_string(
        "from dashboard_pages.lifecycle_view import render_lifecycle_page\n"
        "render_lifecycle_page()"
    ).run()

    assert not app.exception
    assert any(item.label == "Approx. Kafka backlog" and item.value == "Unavailable" for item in app.metric)
    assert any(item.label == "Offsets passed retention" and item.value == "Unavailable" for item in app.metric)
    assert any("does not prove that the processor stopped" in item.value for item in app.warning)


def test_lifecycle_filters_and_selection_survive_new_events(monkeypatch) -> None:
    """Search move targets and keep the selected log action when newer rows arrive."""
    monkeypatch.setattr(lifecycle_view, "MODE", "live")
    monkeypatch.setattr(lifecycle_view, "read_gold", lambda: pd.DataFrame(columns=pd.Index(["minute_utc", "wiki", "namespace", "title", "changes"])))
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_progress", lambda: None)
    rows = [
        {"wiki": "enwiki", "namespace": 0, "title": "Old title", "target_title": "New title", "log_id": 1, "event_time": pd.Timestamp("2026-12-11T10:00:00Z"), "log_action": "move"},
        {"wiki": "enwiki", "namespace": 0, "title": "Protected page", "target_title": None, "log_id": 2, "event_time": pd.Timestamp("2026-12-11T11:00:00Z"), "log_action": "protect"},
    ]
    monkeypatch.setattr(lifecycle_view, "read_lifecycle_silver", lambda: pd.DataFrame(rows))
    app = AppTest.from_string(
        "from dashboard_pages.lifecycle_view import render_lifecycle_page\n"
        "render_lifecycle_page()"
    ).run()
    assert not app.exception
    event_picker = next(item for item in app.selectbox if item.label == "Lifecycle event")
    event_picker.set_value(("Kafka Silver", "enwiki", "1")).run()
    assert any(item.value == "Old title" for item in app.subheader)

    rows.append({"wiki": "enwiki", "namespace": 0, "title": "Newest", "target_title": None, "log_id": 3, "event_time": pd.Timestamp("2026-12-11T12:00:00Z"), "log_action": "delete"})
    app.run()
    assert not app.exception
    assert any(item.value == "Old title" for item in app.subheader)

    app.text_input[0].set_value("NEW TITLE").run()
    assert not app.exception
    assert any(item.value == "Old title" for item in app.subheader)
    assert any("Matching lifecycle events: 1" in item.value for item in app.caption)

    app.text_input[0].set_value("no match").run()
    assert any("No lifecycle events match" in item.value for item in app.info)

    app.text_input[0].set_value("").run()
    app.multiselect[0].set_value(["protect"]).run()
    assert not app.exception
    assert any(item.value == "Protected page" for item in app.subheader)
    assert any("Matching lifecycle events: 1" in item.value for item in app.caption)

    next(item for item in app.selectbox if item.label == "Event dates (UTC)").set_value("Custom range").run()
    app.date_input[0].set_value((date(2026, 12, 10), date(2026, 12, 10))).run()
    assert not app.exception
    assert any("No lifecycle events match" in item.value for item in app.info)
