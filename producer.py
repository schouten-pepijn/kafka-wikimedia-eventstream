"""Read Wikimedia's event stream and publish selected changes to Kafka.

The saved SSE cursor lets the producer request a resume after reconnecting.
Selected events move the cursor forward only after Kafka acknowledges delivery;
ignored events can be skipped safely because they are outside this lab's data.
"""

import json
import logging
import os
import time
from datetime import UTC, datetime

import httpx
from confluent_kafka import KafkaError, Message, Producer
from httpx_sse import ServerSentEvent, SSEError, connect_sse
from tenacity import (
    RetryCallState,
    Retrying,
    before_sleep_log,
    retry_if_exception,
    stop_never,
    wait_exponential_jitter,
)

from config import (
    BOOTSTRAP,
    EDIT_TYPES,
    LIFECYCLE_LOG_TYPES,
    LIFECYCLE_TOPIC,
    MODE,
    ROOT,
    TOPIC,
    WIKIS,
    atomic_json,
    read_json,
)

LOGGER = logging.getLogger(__name__)


def kafka_producer() -> Producer:
    """Create the Kafka producer used by the live event stream.

    Idempotence and ``acks=all`` ask Kafka to confirm replicated delivery and
    reduce duplicate writes caused by producer retries. Compression reduces
    the size of JSON records sent over the connection.
    """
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


def publish(
    producer: Producer,
    topic: str,
    key: str,
    payload: str,
) -> tuple[int, int]:
    """Publish one record and wait for Kafka's delivery result.

    Args:
        producer: An initialized Confluent Kafka producer.
        topic: Kafka topic that receives this event.
        key: The Kafka key, used to route related page changes consistently.
        payload: The event JSON exactly as received from Wikimedia.

    Returns:
        The partition and offset assigned to the acknowledged Kafka record.

    Raises:
        RuntimeError: If delivery times out, returns no callback, or fails.
    """
    results: list[tuple[KafkaError | None, Message]] = []

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        # Kafka calls this after it knows whether the record was delivered.
        results.append((error, message))

    # Spark uses this header to compare producer receipt time with event time.
    received_at = datetime.now(tz=UTC).isoformat()
    # Records with the same wiki and title use the same Kafka key.
    producer.produce(
        topic,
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
    """Handle one SSE event and publish it if it belongs in this lab.

    The return value tells the stream loop whether it may advance its saved
    cursor. Ignored, malformed, and out-of-scope events are handled and can be
    passed over. A selected event is handled only after ``publish`` succeeds.
    An SSE error or Kafka delivery failure raises so the cursor does not move
    past a potentially lost event.

    Args:
        event: One event yielded by Wikimedia's Server-Sent Events stream.
        producer: The Kafka producer that receives selected event payloads.

    Returns:
        ``True`` when the caller may advance the source cursor.

    Raises:
        SSEError: When Wikimedia sends an SSE error event.
        RuntimeError: When Kafka cannot acknowledge a selected event.
    """
    if event.event != "message":
        if event.event == "error":
            raise SSEError("Wikimedia returned an SSE error event")
        # Ignore other event types, but allow their source cursor to advance.
        LOGGER.debug("Ignoring unsupported SSE event type %r", event.event)
        return True

    try:
        payload = json.loads(event.data)
    except json.JSONDecodeError:
        LOGGER.warning("Skipping malformed JSON from Wikimedia")
        return True

    if not isinstance(payload, dict):
        LOGGER.warning("Skipping a Wikimedia payload that is not a JSON object")
        return True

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
        return True

    # Ignore events outside our selected wikis or without a usable page title.
    if wiki not in WIKIS or not title.strip():
        return True

    # Keep page edits on their existing topic and key scheme.
    if change_type in EDIT_TYPES:
        publish(producer, TOPIC, f"{wiki}:{title}", event.data)
    elif change_type == "log":
        # Send only the lifecycle log categories used by the dashboard.
        log_type = payload.get("log_type")
        if not isinstance(log_type, str) or log_type not in LIFECYCLE_LOG_TYPES:
            return True

        # A log ID uniquely identifies this lifecycle record within its wiki.
        log_id = payload.get("log_id")
        if isinstance(log_id, bool) or not isinstance(log_id, int):
            LOGGER.warning("Skipping a lifecycle log with an invalid log_id")
            return True

        publish(
            producer,
            LIFECYCLE_TOPIC,
            f"{wiki}:log:{log_id}",
            event.data,
        )

    return True


URL = "https://stream.wikimedia.org/v2/stream/recentchange"
BACKOFF = wait_exponential_jitter(initial=1, max=60, jitter=0.5)


def is_retryable(exc: BaseException) -> bool:
    """Return whether a stream failure is likely to recover on another try.

    Network/SSE interruptions and HTTP 408, 429, and 5xx responses are
    temporary. Other HTTP statuses usually indicate a request/configuration
    problem and are allowed to fail immediately.

    Args:
        exc: The exception raised while connecting to or reading the stream.

    Returns:
        ``True`` when Tenacity should retry this exception.
    """
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return status >= 500 or status in {408, 429}

    return isinstance(exc, (httpx.RequestError, SSEError))


def wait_before_retry(retry_state: RetryCallState) -> float:
    """Choose the retry delay from backoff and an optional server hint.

    Tenacity supplies the failed attempt in ``retry_state``. The exponential
    backoff spreads clients over time; a numeric ``Retry-After`` header is a
    minimum delay, so the client never retries earlier than the server asks.

    Args:
        retry_state: Tenacity's state for the failed attempt.

    Returns:
        The number of seconds to wait before trying again.
    """
    delay = BACKOFF(retry_state)
    outcome = retry_state.outcome
    exc = outcome.exception() if outcome is not None else None

    if isinstance(exc, httpx.HTTPStatusError):
        retry_after = exc.response.headers.get("Retry-After", "")
        if retry_after.isdigit():
            delay = max(delay, float(retry_after))

    return delay


def main() -> None:
    """Run the live producer until it is stopped or a permanent error occurs.

    The producer reads the last saved SSE event ID and sends it as
    ``Last-Event-ID`` when reconnecting. It periodically saves newer IDs after
    handled events, so a crash may replay a short overlap; Silver later
    deduplicates events by ID.

    The function requires ``WIKI_USER_AGENT`` and writes the source cursor under
    the selected data root. It runs until interrupted or a non-retryable error
    occurs.
    """
    if MODE != "live":
        raise SystemExit("Use seed.py to publish fixtures in demo mode.")

    # Wikimedia asks clients to identify themselves with a name and contact.
    user_agent = os.environ.get("WIKI_USER_AGENT", "").strip()
    if not user_agent:
        raise SystemExit(
            "Set WIKI_USER_AGENT to a lab name and your contact information."
        )

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    cursor_path = ROOT / "source_cursor.json"
    saved_cursor = read_json(cursor_path, {}).get("last_event_id")
    if saved_cursor is not None and not isinstance(saved_cursor, str):
        raise TypeError(f"{cursor_path} field 'last_event_id' must be a string")

    cursor: str | None = saved_cursor
    producer = kafka_producer()
    last_saved_at = 0.0

    # Reuse one HTTP client while the producer reconnects to the stream.
    with httpx.Client(timeout=httpx.Timeout(45.0, connect=10.0)) as client:
        retryer = Retrying(
            retry=retry_if_exception(is_retryable),
            wait=wait_before_retry,
            stop=stop_never,
            before_sleep=before_sleep_log(LOGGER, logging.WARNING),
            reraise=True,
        )

        for attempt in retryer:
            with attempt:
                headers = {"User-Agent": user_agent}
                if cursor:
                    # Ask Wikimedia to resume after the last saved event.
                    headers["Last-Event-ID"] = cursor

                with connect_sse(client, "GET", URL, headers=headers) as source:
                    source.response.raise_for_status()
                    LOGGER.info("Connected to Wikimedia, resuming=%s", bool(cursor))

                    for event in source.iter_sse():
                        handled = handle_sse(event, producer)

                        # handle_sse returns after Kafka confirms any selected record.
                        if handled and event.id:
                            cursor = event.id
                            now = time.monotonic()

                            # Saving periodically trades a small replay window for fewer disk writes.
                            if now - last_saved_at >= 2.0:
                                atomic_json(cursor_path, {"last_event_id": cursor})
                                last_saved_at = now

                # A normally closed stream must reconnect, so treat EOF as retryable.
                raise SSEError("Wikimedia event stream ended")


if __name__ == "__main__":
    main()
