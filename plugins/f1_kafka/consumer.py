"""Kafka consumer: reads JSON messages from a topic until it is idle."""

import json
import logging
import time

from confluent_kafka import Consumer, KafkaError, KafkaException

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_IDLE_TIMEOUT_SECONDS,
    KAFKA_HELLO_CONSUMER_GROUP,
    KAFKA_HELLO_TOPIC,
    KAFKA_POLL_TIMEOUT_SECONDS,
)

log = logging.getLogger(__name__)


def consume_messages(
    topic,
    group_id,
    handler,
    idle_timeout_seconds=KAFKA_CONSUMER_IDLE_TIMEOUT_SECONDS,
):
    """Read messages from `topic` and call `handler(message_dict)` for each.

    Stops when no new message arrives for `idle_timeout_seconds`, so it can run
    as an Airflow task that finishes. The offset is committed only after the
    handler succeeded, so a crashed run reads the unfinished message again
    (at-least-once). Returns the number of processed messages.
    """
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": group_id,
            # A new group starts from the beginning of the topic.
            "auto.offset.reset": "earliest",
            # We commit ourselves, after the message is processed.
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])

    processed = 0
    last_message_time = time.monotonic()
    try:
        while time.monotonic() - last_message_time < idle_timeout_seconds:
            msg = consumer.poll(KAFKA_POLL_TIMEOUT_SECONDS)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            handler(json.loads(msg.value().decode("utf-8")))
            consumer.commit(message=msg, asynchronous=False)
            processed += 1
            last_message_time = time.monotonic()
    finally:
        # Leave the consumer group cleanly and release the connection.
        consumer.close()

    log.info("Processed %d message(s) from topic %s", processed, topic)
    return processed


if __name__ == "__main__":
    # Hello world: print every message that arrived in the test topic.
    count = consume_messages(
        KAFKA_HELLO_TOPIC,
        KAFKA_HELLO_CONSUMER_GROUP,
        handler=print,
    )
    print(f"Read {count} message(s) from {KAFKA_HELLO_TOPIC}")