import pandas as pd

from dashboard_pages.lifecycle_timeline import select_page_timeline


def test_select_page_timeline_keeps_gridley_events_in_window() -> None:
    gold = pd.DataFrame(
        [
            {
                "minute_utc": "2026-12-11T21:47:00Z",
                "wiki": "enwiki",
                "namespace": 0,
                "title": "Gridley, Kansas",
                "change_type": "edit",
                "changes": 1,
            },
            {
                "minute_utc": "2026-12-11T21:48:00Z",
                "wiki": "enwiki",
                "namespace": 0,
                "title": "Gridley, Kansas",
                "change_type": "edit",
                "changes": 1,
            },
            {
                "minute_utc": "2026-12-11T22:08:00Z",
                "wiki": "enwiki",
                "namespace": 0,
                "title": "Gridley, Kansas",
                "change_type": "edit",
                "changes": 2,
            },
            {
                "minute_utc": "2026-12-11T22:16:00Z",
                "wiki": "enwiki",
                "namespace": 0,
                "title": "Gridley, Kansas",
                "change_type": "edit",
                "changes": 1,
            },
            {
                "minute_utc": "2026-12-11T22:08:00Z",
                "wiki": "enwiki",
                "namespace": 0,
                "title": "Another page",
                "change_type": "edit",
                "changes": 4,
            },
        ]
    )
    lifecycle_events = pd.DataFrame(
        [
            {
                "event_time": "2026-12-11T22:07:12Z",
                "wiki": "enwiki",
                "namespace": 0,
                "title": "Gridley, Kansas",
                "action": "protect",
            },
            {
                "event_time": "2026-12-11T22:07:12Z",
                "wiki": "enwiki",
                "namespace": 0,
                "title": "Another page",
                "action": "delete",
            },
        ]
    )

    selected_gold, selected_events = select_page_timeline(
        gold=gold,
        lifecycle_events=lifecycle_events,
        wiki="enwiki",
        title="Gridley, Kansas",
        start=pd.Timestamp("2026-12-11T21:40:00Z"),
        end=pd.Timestamp("2026-12-11T22:15:00Z"),
    )

    assert selected_gold["minute_utc"].tolist() == [
        pd.Timestamp("2026-12-11T21:47:00Z"),
        pd.Timestamp("2026-12-11T21:48:00Z"),
        pd.Timestamp("2026-12-11T22:08:00Z"),
    ]
    assert selected_gold["changes"].tolist() == [1, 1, 2]
    assert selected_events["action"].tolist() == ["protect"]
