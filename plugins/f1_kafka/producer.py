"""Kafka producer: sends JSON messages to a topic."""

import json
import logging

from confluent_kafka import Producer

from f1_kafka.common import create_topic
from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_FLUSH_TIMEOUT_SECONDS,
    KAFKA_HELLO_TOPIC,
)

log = logging.getLogger(__name__)


def produce_messages(topic, messages, key = None):
    """Send each dict in `messages` to `topic` as a JSON message.

    Returns the number of messages confirmed by the broker. Raises if any
    message was not delivered.
    """
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            # Wait for the broker to confirm, and do not create duplicates on retry.
            "acks": "all",
            "enable.idempotence": True,
        }
    )

    delivered = 0
    errors = []

    def on_delivery(err, msg):
        # Called from poll()/flush() once the broker answered for a message.
        nonlocal delivered
        if err is not None:
            errors.append(str(err))
        else:
            delivered += 1

    for message in messages:
        producer.produce(
            topic,
            key=key,
            value=json.dumps(message).encode("utf-8"),
            callback=on_delivery,
        )
        # Serve delivery callbacks without blocking.
        producer.poll(0)

    # produce() only puts messages in a local buffer. flush() waits until the
    # broker has confirmed all of them (returns how many are still waiting).
    not_sent = producer.flush(KAFKA_FLUSH_TIMEOUT_SECONDS)
    if not_sent:
        raise RuntimeError(f"{not_sent} message(s) were not delivered to {topic}")
    if errors:
        raise RuntimeError(f"Delivery failed for topic {topic}: {errors}")

    log.info("Delivered %d message(s) to topic %s", delivered, topic)
    return delivered


if __name__ == "__main__":
    # Hello world: create the test topic and send 5 made-up messages.
    create_topic(KAFKA_HELLO_TOPIC)
    sent = produce_messages(
        KAFKA_HELLO_TOPIC,
        [{"n": i, "text": "hello"} for i in range(1, 6)],
    )
    print(f"Sent {sent} message(s) to {KAFKA_HELLO_TOPIC}")