"""Consumer for the API data: read the pages from the topics and turn them into rows."""

import logging

from config import KAFKA_API_CONSUMER_GROUP, KAFKA_API_TOPICS
from f1_api.processing import flatten_laps, flatten_pitstops, flatten_results
from f1_kafka.consumer import consume_messages

log = logging.getLogger(__name__)

# How to turn the page of each endpoint into rows. Only these endpoints are read here;
# the other API topics (standings, races) are only stored in bronze for now.
FLATTEN = {
    "laps": flatten_laps,
    "pitstops": flatten_pitstops,
    "results": flatten_results,
}


def consume_api_rows(handler):
    """Read the new messages of the laps, pit stops and results topics and call
    handler(endpoint, rows) for every message, with the rows made from its page.

    The handler decides what happens with the rows (for now it can print or count them;
    later it will upsert them into silver). Returns {endpoint: number of rows}.
    """
    counts = {}
    for endpoint in FLATTEN:
        topic = KAFKA_API_TOPICS[endpoint]
        counts[endpoint] = 0

        def on_message(message, endpoint=endpoint):
            rows = FLATTEN[endpoint]([message["page"]])
            handler(endpoint, rows)
            counts[endpoint] += len(rows)

        consume_messages(topic, KAFKA_API_CONSUMER_GROUP, on_message)
    log.info("Rows read from the API topics: %s", counts)
    return counts