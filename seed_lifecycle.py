"""Publish one repeatable lifecycle fixture to the demo Kafka topic."""

import argparse
import json
import logging

from config import LIFECYCLE_TOPIC, MODE
from kafka_delivery import kafka_producer, publish

LOGGER = logging.getLogger(__name__)

# Fixed source identity and timestamp make repeated publications duplicates.
FIXTURE = {
    "meta": {"id": "demo-lifecycle-move-1", "dt": "2026-12-12T10:00:00Z"},
    "id": 800001,
    "timestamp": 1797069600,
    "type": "log",
    "wiki": "enwiki",
    "namespace": 0,
    "title": "Lifecycle demo old title",
    "log_id": 900001,
    "log_type": "move",
    "log_action": "move",
    "log_params": {"target": "Lifecycle demo new title"},
}

RECOVERY_FIXTURE = {
    **FIXTURE,
    "meta": {"id": "demo-lifecycle-recovery-1", "dt": "2026-12-12T10:00:00Z"},
    "id": 800002,
    "log_id": 900002,
    "title": "Lifecycle recovery old title",
    "log_params": {"target": "Lifecycle recovery new title"},
}


def main() -> None:
    """Publish one fixture and log its acknowledged Kafka coordinates."""
    if MODE != "demo":
        raise SystemExit("Set LAB_MODE=demo to publish lifecycle fixtures.")

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", nargs="?", choices=("move", "recovery"), default="move")
    args = parser.parse_args()
    fixture = FIXTURE if args.fixture == "move" else RECOVERY_FIXTURE
    kafka = kafka_producer()
    key = f"{fixture['wiki']}:log:{fixture['log_id']}"
    partition, offset = publish(kafka, LIFECYCLE_TOPIC, key, json.dumps(fixture))
    LOGGER.info("%s partition=%d offset=%d", LIFECYCLE_TOPIC, partition, offset)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    main()
