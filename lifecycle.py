"""Explore Wikipedia page lifecycle events using the MediaWiki Action API."""

import json
import os
from datetime import UTC, datetime, timedelta

import httpx

API_URL = "https://en.wikipedia.org/w/api.php"


def fetch_move_sample(client: httpx.Client) -> list[dict[str, object]]:
    """Fetch up to five recent English Wikipedia page move events."""
    end = datetime.now(UTC)
    start = end - timedelta(days=1)

    response = client.get(
        API_URL,
        params={
            "action": "query",
            "list": "logevents",
            "format": "json",
            "formatversion": 2,
            "letype": "move",
            "leprop": "ids|title|type|timestamp|details",
            "lelimit": 5,
            "ledir": "older",
            "lestart": end.isoformat(),
            "leend": start.isoformat(),
            "maxlag": 5,
        },
    )
    response.raise_for_status()

    payload = response.json()
    if not isinstance(payload, dict):
        raise TypeError("MediaWiki returned a response that is not an object")

    # The Action API can return an error inside a successful HTTP response.
    if "error" in payload:
        raise ValueError("MediaWiki response has no query object")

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
    """Fetch and print a small sample for inspection."""
    user_agent = os.environ.get("WIKI_USER_AGENT", "").strip()
    if not user_agent:
        raise SystemExit(
            "Set WIKI_USER_AGENT to a lab name and your contact information."
        )

    with httpx.Client(
        headers={"User-Agent": user_agent},
        timeout=httpx.Timeout(15.0, connect=5.0),
    ) as client:
        events = fetch_move_sample(client)

    print(f"Returned {len(events)} move events")
    print(json.dumps(events, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
