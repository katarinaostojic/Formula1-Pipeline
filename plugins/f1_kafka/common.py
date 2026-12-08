"""Helpers shared by the Kafka producer and consumer."""

import logging

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_PARTITIONS,
    KAFKA_TOPIC_REPLICATION_FACTOR,
)

log = logging.getLogger(__name__)


def create_topic(
    topic,
    num_partitions=KAFKA_TOPIC_PARTITIONS,
    replication_factor=KAFKA_TOPIC_REPLICATION_FACTOR,
):
    """Create the topic if it does not exist yet. Safe to call repeatedly."""
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    new_topic = NewTopic(
        topic,
        num_partitions=num_partitions,
        replication_factor=replication_factor,
    )

    # create_topics returns one future per topic; result() raises on failure.
    for name, future in admin.create_topics([new_topic]).items():
        try:
            future.result()
            log.info("Created topic %s", name)
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                log.info("Topic %s already exists", name)
            else:
                raise