"""Configure acknowledged Kafka delivery for the live producer and demo seeds."""

from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer

from config import BOOTSTRAP


def kafka_producer() -> Producer:
    """Create the Kafka producer used by live ingestion and demo fixtures.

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
        payload: The event JSON to send without modification.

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
