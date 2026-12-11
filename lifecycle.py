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


def normalize_log_event(event: dict[str, object], wiki: str) -> dict[str, object]:
    """Convert one raw MediaWiki log entry into a consistent event record."""
    log_id = event.get("logid")
    if not isinstance(log_id, int) or isinstance(log_id, bool):
        raise TypeError("Lifecycle event is missing a valid logid")

    timestamp = event.get("timestamp")
    if not isinstance(timestamp, str):
        raise TypeError(f"Lifecycle event {log_id} is missing its timestamp")

    try:
        # MediaWiki timestamps end in Z, which means UTC.
        event_time = datetime.fromisoformat(timestamp)
    except ValueError as exc:
        raise ValueError(
            f"Lifecycle event {log_id} has an invalid timestamp: {timestamp!r}"
        ) from exc

    if event_time.tzinfo is None:
        raise ValueError(f"Lifecycle event {log_id} has a timestamp without a timezone")

    params = event.get("params", {})
    if not isinstance(params, dict):
        raise TypeError(f"Lifecycle event {log_id} has invalid params")

    target_namespace = params.get("target_ns")
    target_title = params.get("target_title")

    return {
        # The wiki is part of the ID because log IDs are local to a wiki.
        "event_id": f"{wiki}:log:{log_id}",
        "wiki": wiki,
        "log_id": log_id,
        "event_time": event_time.astimezone(UTC).isoformat(),
        "log_type": event.get("type"),
        "action": event.get("action"),
        "namespace": event.get("ns"),
        "title": event.get("title"),
        # Keep zero page IDs: MediaWiki uses 0 for some events.
        "page_id": event.get("pageid"),
        "log_page_id": event.get("logpage"),
        "revision_id": event.get("revid"),
        # Move events include these fields; other event types may not.
        "target_namespace": target_namespace,
        "target_title": target_title,
        # Keep the original event-specific details for later analysis.
        "details": params,
    }


def normalize_sample_events(
    sample: dict[str, object],
    wiki: str,
) -> list[dict[str, object]]:
    """Normalize all log events from one saved API sample."""
    response = sample.get("response")
    if not isinstance(response, dict):
        raise TypeError("Lifecycle sample is missing its response object")

    query = response.get("query")
    if not isinstance(query, dict):
        raise TypeError("Lifecycle response is missing its query object")

    events = query.get("logevents")
    if not isinstance(events, list):
        raise TypeError("Lifecycle response is missing its logevents list")

    normalized_events = []
    for event in events:
        if not isinstance(event, dict):
            raise TypeError("Lifecycle response contains an invalid log event")

        normalized_events.append(normalize_log_event(event, wiki))

    return normalized_events


def normalize_snapshot_events(
    snapshot: dict[str, object],
) -> list[dict[str, object]]:
    """Normalize events across every log type in a saved snapshot."""
    wiki = snapshot.get("wiki")
    if not isinstance(wiki, str):
        raise TypeError("Lifecycle snapshot is missing its wiki")

    samples = snapshot.get("samples")
    if not isinstance(samples, dict):
        raise TypeError("Lifecycle snapshot is missing its samples")

    normalized_events = []
    for sample_name, sample in samples.items():
        if not isinstance(sample_name, str) or not isinstance(sample, dict):
            raise TypeError("Lifecycle snapshot contains an invalid sample")

        for event in normalize_sample_events(sample, wiki):
            normalized_events.append(
                {
                    **event,
                    "sample_name": sample_name,
                }
            )

    return normalized_events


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

    snapshot["normalized_events"] = normalize_snapshot_events(snapshot)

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
