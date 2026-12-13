"""Publish repeatable Wikipedia events to the demo Kafka topic."""

import argparse
import json
import logging
from datetime import UTC, datetime, timedelta

from config import MODE, ROOT, TOPIC, atomic_json, read_json
from kafka_delivery import kafka_producer, publish

LOGGER = logging.getLogger(__name__)


def make_event(
    event_id: str | None,
    timestamp: datetime,
    wiki: str,
    title: str,
    *,
    bot: bool = False,
    kind: str = "edit",
    rcid: int = 100,
) -> dict[str, object]:
    """Build one deterministic fixture in Wikimedia's RecentChange shape.

    Args:
        event_id: Stable metadata ID, or ``None`` to exercise the fallback ID.
        timestamp: Time of the edit. The fixtures pass UTC-aware datetimes.
        wiki: Wiki database name such as ``enwiki``.
        title: Page title used in both the payload and Kafka key.
        bot: Whether the edit was made by a bot.
        kind: RecentChange type, usually ``edit`` or ``new`` in this lab.
        rcid: Numeric RecentChange ID used as a fallback identifier.

    Returns:
        A JSON-serializable event dictionary.
    """
    language = wiki.removesuffix("wiki")
    meta: dict[str, object] = {
        "dt": timestamp.isoformat(),
        "domain": f"{language}.wikipedia.org",
    }
    if event_id is not None:
        meta["id"] = event_id

    return {
        "meta": meta,
        "wiki": wiki,
        "title": title,
        "type": kind,
        "bot": bot,
        "id": rcid,
        "timestamp": int(timestamp.timestamp()),
    }


def main() -> None:
    """Publish the requested deterministic fixture set to the demo topic.

    ``first`` creates and saves a shared time anchor. ``second`` reuses it and
    publishes a duplicate, a late event, a new page, and invalid JSON.
    ``crash`` publishes one separate event for the recovery exercise. The
    command writes to Kafka and updates ``fixture_anchor.json`` on first use.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("first", "second", "crash"))
    args = parser.parse_args()

    if MODE != "demo":
        raise SystemExit("Set LAB_MODE=demo to publish fixture messages.")

    # Reuse one saved time anchor so repeat runs preserve the same event times.
    anchor_path = ROOT / "fixture_anchor.json"
    anchor_value = read_json(anchor_path, {}).get("utc")

    if anchor_value is not None and not isinstance(anchor_value, str):
        raise TypeError(f"{anchor_path} field 'utc' must be a string")

    if anchor_value:
        anchor = datetime.fromisoformat(anchor_value)
    elif args.step == "first":
        anchor = datetime.now(tz=UTC).replace(second=0, microsecond=0)
        atomic_json(anchor_path, {"utc": anchor.isoformat()})
    else:
        raise SystemExit("Publish the 'first' fixture to establish its time anchor.")

    edit_a = make_event(
        "demo-a",
        anchor - timedelta(seconds=70),
        "enwiki",
        "Kafka",
    )
    bot_edit = make_event(
        "demo-b",
        anchor - timedelta(seconds=15),
        "nlwiki",
        "Wikipedia",
        bot=True,
    )
    late_edit = make_event(
        "demo-c",
        anchor - timedelta(seconds=95),
        "enwiki",
        "Kafka",
    )
    new_page = make_event(
        None,
        anchor,
        "nlwiki",
        "Streaming",
        kind="new",
        rcid=3004,
    )
    # Keep the recovery fixture distinct from events already in demo Silver.
    crash_edit = make_event(
        "demo-f",
        anchor,
        "enwiki",
        "Checkpointing recovery",
    )

    fixtures: dict[str, list[dict[str, object] | str]] = {
        "first": [edit_a, bot_edit],
        "second": [
            edit_a,  # Repeat the same ID so Silver's deduplication can be observed.
            late_edit,
            new_page,
            "{invalid fixture JSON",
        ],
        "crash": [crash_edit],
    }

    kafka = kafka_producer()
    for item in fixtures[args.step]:
        if isinstance(item, dict):
            key = f"{item['wiki']}:{item['title']}"
            payload = json.dumps(item)
        else:
            # Keep one invalid JSON record to exercise the processing error path.
            key = "invalid-fixture"
            payload = item

        partition, offset = publish(kafka, TOPIC, key, payload)
        LOGGER.info("%s partition=%d offset=%d", TOPIC, partition, offset)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    main()
