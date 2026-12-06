from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer

from config import BOOTSTRAP, TOPIC


def kafka_producer() -> Producer:
    """Create the Kafka producer with acknowledged, idempotent delivery."""
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "message.timeout.ms": 10_000,
        }
    )


def publish(producer: Producer, key: str, payload: str) -> tuple[int, int]:
    """Publish one record and return its Kafka partition and offset."""
    results: list[tuple[KafkaError | None, Message]] = []

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        results.append((error, message))

    received_at = datetime.now(tz=UTC).isoformat()
    producer.produce(
        TOPIC,
        key=key.encode("utf-8"),
        value=payload.encode("utf-8"),
        headers=[("received_at", received_at.encode("utf-8"))],
        on_delivery=on_delivery,
    )

    pending = producer.flush(12)
    if pending:
        raise RuntimeError("Kafka delivery did not finish before the timeout")
    if not results:
        raise RuntimeError("Kafka did not return a delivery result")

    error, message = results[0]
    if error is not None:
        raise RuntimeError(f"Kafka delivery failed: {error!r}")

    return message.partition(), message.offset()
