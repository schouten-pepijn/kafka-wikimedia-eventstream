"""Explore Wikipedia page lifecycle events using the MediaWiki Action API."""

import json
import os
from datetime import UTC, datetime, timedelta

import httpx

API_URL = "https://en.wikipedia.org/w/api.php"


def fetch_log_sample(
    client: httpx.Client,
    log_type: str,
    action: str | None = None,
) -> list[dict[str, object]]:
    """Fetch up to five recent events for one MediaWiki log type."""
    if log_type not in {"move", "protect", "delete"}:
        raise ValueError(f"Unsupported log type: {log_type}")

    end = datetime.now(UTC)
    start = end - timedelta(days=1)

    params: dict[str, str | int] = {
        "action": "query",
        "list": "logevents",
        "format": "json",
        "formatversion": 2,
        "letype": log_type,
        "leprop": "ids|title|type|timestamp|details",
        "lelimit": 5,
        "ledir": "older",
        "lestart": end.isoformat(),
        "leend": start.isoformat(),
        "maxlag": 5,
    }

    if action is not None:
        params["leaction"] = action

    response = client.get(API_URL, params=params)
    response.raise_for_status()

    payload = response.json()
    if not isinstance(payload, dict):
        raise TypeError("MediaWiki returned a response that is not an object")

    # The Action API can return an error inside a successful HTTP response.
    if "error" in payload:
        raise RuntimeError(f"MediaWiki API error: {payload['error']}")

    query = payload.get("query")
    if not isinstance(query, dict):
        raise TypeError("MediaWiki response has no query object")

    events = query.get("logevents")
    if not isinstance(events, list) or not all(
        isinstance(event, dict) for event in events
    ):
        raise ValueError("MediaWiki response has invalid logevents")

    return events


def main() -> None:
    """Fetch and print small samples for inspection."""
    user_agent = os.environ.get("WIKI_USER_AGENT", "").strip()
    if not user_agent:
        raise SystemExit(
            "Set WIKI_USER_AGENT to a lab name and your contact information."
        )

    with httpx.Client(
        headers={"User-Agent": user_agent},
        timeout=httpx.Timeout(15.0, connect=5.0),
    ) as client:
        for log_type in ("move", "protect", "delete"):
            events = fetch_log_sample(client, log_type)

            print(f"\n{log_type}: returned {len(events)} events")
            print(json.dumps(events, indent=2, ensure_ascii=False))

        restore_events = fetch_log_sample(client, "delete", "delete/restore")

        print(f"\nrestore: returned {len(restore_events)} events")
        print(json.dumps(restore_events, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
