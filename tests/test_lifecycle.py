from datetime import UTC, datetime

import httpx

from lifecycle import fetch_log_sample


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
