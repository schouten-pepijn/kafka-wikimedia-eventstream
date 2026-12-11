from datetime import UTC, datetime

import httpx

from lifecycle import (
    fetch_log_sample,
    normalize_log_event,
    normalize_sample_events,
    normalize_snapshot_events,
)


def test_normalize_snapshot_events_combines_samples() -> None:
    move_event: dict[str, object] = {
        "logid": 123,
        "type": "move",
        "action": "move",
        "timestamp": "2026-12-11T22:07:37Z",
        "params": {"target_title": "New title"},
    }
    restore_event: dict[str, object] = {
        "logid": 456,
        "type": "delete",
        "action": "restore",
        "timestamp": "2026-12-11T22:08:37Z",
        "params": {"count": {"revisions": 3, "files": 0}},
    }
    snapshot: dict[str, object] = {
        "wiki": "enwiki",
        "samples": {
            "move": {
                "response": {"query": {"logevents": [move_event]}},
            },
            "restore": {
                "response": {"query": {"logevents": [restore_event]}},
            },
        },
    }

    events = normalize_snapshot_events(snapshot)

    assert len(events) == 2
    assert events[0]["sample_name"] == "move"
    assert events[0]["action"] == "move"
    assert events[1]["sample_name"] == "restore"
    assert events[1]["action"] == "restore"


def test_normalize_sample_events_handles_multiple_event_types() -> None:
    sample: dict[str, object] = {
        "response": {
            "query": {
                "logevents": [
                    {
                        "logid": 123,
                        "type": "move",
                        "action": "move",
                        "timestamp": "2026-12-11T22:07:37Z",
                        "params": {"target_title": "New title"},
                    },
                    {
                        "logid": 456,
                        "type": "delete",
                        "action": "restore",
                        "timestamp": "2026-12-11T22:08:37Z",
                        "params": {"count": {"revisions": 3, "files": 0}},
                    },
                ]
            }
        }
    }

    events = normalize_sample_events(sample, wiki="enwiki")

    assert len(events) == 2
    assert events[0]["event_id"] == "enwiki:log:123"
    assert events[0]["action"] == "move"
    assert events[1]["event_id"] == "enwiki:log:456"
    assert events[1]["log_type"] == "delete"
    assert events[1]["action"] == "restore"


def test_normalize_log_event_preserves_move_details() -> None:
    raw_event: dict[str, object] = {
        "logid": 123,
        "ns": 118,
        "title": "Draft:Example page",
        "pageid": 0,
        "logpage": 456,
        "revid": 789,
        "type": "move",
        "action": "move",
        "timestamp": "2026-12-11T22:07:37Z",
        "params": {
            "target_ns": 0,
            "target_title": "Example page",
            "suppressredirect": False,
        },
    }

    normalized = normalize_log_event(raw_event, wiki="enwiki")

    assert normalized["event_id"] == "enwiki:log:123"
    assert normalized["event_time"] == "2026-12-11T22:07:37+00:00"
    assert normalized["page_id"] == 0
    assert normalized["target_namespace"] == 0
    assert normalized["target_title"] == "Example page"
    assert normalized["details"] == raw_event["params"]


def test_fetch_log_sample_records_request_and_response() -> None:
    start = datetime(2026, 12, 10, 22, 0, tzinfo=UTC)
    end = datetime(2026, 12, 11, 22, 0, tzinfo=UTC)

    api_response = {
        "continue": {"lecontinue": "next-page", "continue": "-||"},
        "query": {
            "logevents": [
                {
                    "logid": 123,
                    "title": "Example page",
                    "type": "delete",
                    "action": "restore",
                    "timestamp": "2026-12-11T21:00:00Z",
                    "params": {"count": {"revisions": 3, "files": 0}},
                }
            ]
        },
    }

    def handle_request(request: httpx.Request) -> httpx.Response:
        assert request.url.params["letype"] == "delete"
        assert request.url.params["leaction"] == "delete/restore"
        assert request.url.params["lestart"] == end.isoformat()
        assert request.url.params["leend"] == start.isoformat()
        return httpx.Response(200, json=api_response)

    # MockTransport supplies a predictable response without calling Wikipedia.
    with httpx.Client(transport=httpx.MockTransport(handle_request)) as client:
        sample = fetch_log_sample(
            client,
            "delete",
            start,
            end,
            action="delete/restore",
        )

    assert sample["response"] == api_response
    assert sample["request"] == {
        "action": "query",
        "list": "logevents",
        "format": "json",
        "formatversion": 2,
        "letype": "delete",
        "leprop": "ids|title|type|timestamp|details",
        "lelimit": 5,
        "ledir": "older",
        "lestart": end.isoformat(),
        "leend": start.isoformat(),
        "maxlag": 5,
        "leaction": "delete/restore",
    }
