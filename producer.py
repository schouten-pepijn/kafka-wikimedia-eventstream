import json
import logging
from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer
from httpx_sse import ServerSentEvent, SSEError

from config import BOOTSTRAP, EDIT_TYPES, TOPIC, WIKIS

LOGGER = logging.getLogger(__name__)


def kafka_producer() -> Producer:
    """Create the Kafka producer with acknowledged, idempotent delivery."""
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            # Idempotence and full acknowledgements make broker retries safer.
            "enable.idempotence": True,
            "acks": "all",
            # Compress the JSON records to reduce the amount sent to Kafka.
            "compression.type": "lz4",
            "message.timeout.ms": 10_000,
        }
    )


def publish(producer: Producer, key: str, payload: str) -> tuple[int, int]:
    """Publish one record and return its Kafka partition and offset."""
    results: list[tuple[KafkaError | None, Message]] = []

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        # Kafka calls this after it knows whether the record was delivered.
        results.append((error, message))

    # Spark uses this header to compare producer receipt time with event time.
    received_at = datetime.now(tz=UTC).isoformat()
    # Records with the same wiki and title use the same Kafka key.
    producer.produce(
        TOPIC,
        key=key.encode("utf-8"),
        value=payload.encode("utf-8"),
        headers=[("received_at", received_at.encode("utf-8"))],
        on_delivery=on_delivery,
    )

    # Process the delivery callback and wait up to 12 seconds for Kafka.
    pending = producer.flush(12)
    if pending:
        raise RuntimeError("Kafka delivery did not finish before the timeout")
    if not results:
        raise RuntimeError("Kafka did not return a delivery result")

    error, message = results[0]
    if error is not None:
        raise RuntimeError(f"Kafka delivery failed: {error!r}")

    return message.partition(), message.offset()


def handle_sse(event: ServerSentEvent, producer: Producer) -> bool:
    """Filter one SSE event and publish it when it is a selected Wikipedia change."""
    # Return True only when this event is safe for the caller to move past.
    if event.event != "message":
        if event.event == "error":
            raise SSEError("Wikimedia returned an SSE error event")
        return False

    try:
        payload = json.loads(event.data)
    except json.JSONDecodeError:
        LOGGER.warning("Skipping malformed JSON from Wikimedia")
        return False

    if not isinstance(payload, dict):
        LOGGER.warning("Skipping a Wikimedia payload that is not a JSON object")
        return False

    # Wikimedia sends canary events as connection checks, not real edits.
    meta = payload.get("meta")
    if isinstance(meta, dict) and meta.get("domain") == "canary":
        return True

    wiki = payload.get("wiki")
    change_type = payload.get("type")
    title = payload.get("title")

    # Check types before comparing fields or building the Kafka key.
    if (
        not isinstance(wiki, str)
        or not isinstance(change_type, str)
        or not isinstance(title, str)
    ):
        LOGGER.warning("Skipping a Wikimedia payload with invalid change fields")
        return False

    # Valid events outside our filters are still handled, so the cursor can advance.
    if wiki in WIKIS and change_type in EDIT_TYPES and title.strip():
        publish(producer, f"{wiki}:{title}", event.data)

    return True
