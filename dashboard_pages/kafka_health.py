"""Read Kafka watermarks to estimate backlog and offsets past retention."""

import logging
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition

from config import BOOTSTRAP, TOPIC

LOGGER = logging.getLogger(__name__)


def kafka_offset_counts(
    progress: dict[str, object],
    topic: str = TOPIC,
    *,
    require_saved_offsets: bool = False,
) -> tuple[int, int] | None:
    """Estimate retained backlog from Kafka watermarks and Spark's next offsets.

    Args:
        progress: Snapshot written after Spark completed its last microbatch.
        topic: Kafka topic whose offsets should be examined.
        require_saved_offsets: Require an explicitly saved offset for each
            discovered partition and reject a mismatched snapshot topic.

    Returns:
        ``(backlog, passed_retention)`` or ``None`` when the snapshot or Kafka
        metadata is unavailable. Backlog counts retained offsets Spark has not
        reached. Passed-retention counts offsets Kafka has already deleted.
        This is not Kafka consumer-group lag because this dashboard does not
        join or maintain a consumer group.
    """
    if require_saved_offsets and progress.get("topic") != topic:
        return None

    all_offsets = progress.get("next_offsets")
    if not isinstance(all_offsets, dict):
        return None

    topic_offsets = all_offsets.get(topic)
    if not isinstance(topic_offsets, dict):
        return None

    try:
        # This temporary group ID is not joined: the client never subscribes,
        # assigns partitions, polls records, or commits offsets.
        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"wiki-dashboard-{uuid4()}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
            }
        )
        if consumer is None:
            return None

        try:
            topic_metadata = consumer.list_topics(topic, timeout=5).topics.get(topic)
            if topic_metadata is None or topic_metadata.error is not None:
                return None
            if require_saved_offsets and not topic_metadata.partitions:
                return None

            backlog = 0
            passed_retention = 0

            for partition_id in topic_metadata.partitions:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition_id),
                    timeout=5,
                )
                if low < 0 or high < 0:
                    return None

                # Strict lifecycle checks cannot estimate a missing partition.
                # The existing edit dashboard instead starts at Kafka's low
                # watermark when a saved offset is missing.
                if require_saved_offsets and str(partition_id) not in topic_offsets:
                    return None
                next_offset = topic_offsets.get(str(partition_id), low)
                if (
                    isinstance(next_offset, bool)
                    or not isinstance(next_offset, int)
                    or next_offset < 0
                ):
                    return None
                if require_saved_offsets and (high < low or next_offset > high):
                    return None

                # Low is the first retained offset. If Spark's next offset is
                # lower, the difference counts offsets no longer in Kafka.
                passed_retention += max(0, low - next_offset)

                # High is the next offset Kafka would write, not a record's
                # offset. Count the retained range Spark has not yet reached.
                backlog += max(0, high - max(low, next_offset))

            return backlog, passed_retention
        finally:
            consumer.close()

    except KafkaException:
        LOGGER.exception("Could not query Kafka offsets for topic %s", topic)
        return None
