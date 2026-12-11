"""Explore Wikipedia page lifecycle events using the MediaWiki Action API."""

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

API_URL = "https://en.wikipedia.org/w/api.php"


def fetch_log_sample(
    client: httpx.Client,
    log_type: str,
    start: datetime,
    end: datetime,
    action: str | None = None,
) -> dict[str, object]:
    """Fetch one limited page of log events and retain the request metadata."""
    if log_type not in {"move", "protect", "delete"}:
        raise ValueError(f"Unsupported log type: {log_type}")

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

    return {
        "request": params,
        "response": payload,
    }


def main() -> None:
    """Fetch bounded lifecycle samples and save their raw responses."""
    user_agent = os.environ.get("WIKI_USER_AGENT", "").strip()
    if not user_agent:
        raise SystemExit(
            "Set WIKI_USER_AGENT to a lab name and your contact information."
        )

    end = datetime.now(UTC)
    start = end - timedelta(days=1)

    with httpx.Client(
        headers={"User-Agent": user_agent},
        timeout=httpx.Timeout(15.0, connect=5.0),
    ) as client:
        samples = {
            "move": fetch_log_sample(client, "move", start, end),
            "protect": fetch_log_sample(client, "protect", start, end),
            "delete": fetch_log_sample(client, "delete", start, end),
            "restore": fetch_log_sample(
                client,
                "delete",
                start,
                end,
                action="delete/restore",
            ),
        }

    snapshot = {
        "source": "mediawiki_action_api",
        "wiki": "enwiki",
        "api_url": API_URL,
        "fetched_at": datetime.now(UTC).isoformat(),
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "sample_limit_per_request": 5,
        "samples": samples,
    }

    output_dir = Path("data") / "lifecycle"
    output_dir.mkdir(parents=True, exist_ok=True)

    # Include microseconds so each run gets its own inspectable sample.
    filename = f"sample-{end:%Y%m%dT%H%M%S%fZ}.json"
    output_path = output_dir / filename

    with output_path.open("x", encoding="utf-8") as file:
        json.dump(snapshot, file, indent=2, ensure_ascii=False)

    print(f"Saved lifecycle sample to {output_path}")


if __name__ == "__main__":
    main()
