
"""Bronze loader for the API data: store every Kafka message in its bronze table, as it came.

One row is one message, i.e. one API page. Nothing is cleaned or flattened here, so bronze
shows exactly what the API returned. If something is wrong later, this is where we look
to see whether the problem is in the API answer or in our processing.
"""

import logging

from psycopg2.extras import Json

from config import (
    BRONZE_API_TABLES,
    KAFKA_API_BRONZE_CONSUMER_GROUP,
    KAFKA_API_SEASON_TOPICS,
    KAFKA_API_TOPICS,
)
from f1_api.producer import create_api_topics
from f1_kafka.consumer import consume_messages
from f1_shared.common import get_connection, build_insert_sql

log = logging.getLogger(__name__)

# Primary key of the bronze tables. A page is identified by its race (or season) and by
# the position of its first record in the whole answer (MRData.offset: 0, 100, 200, ...).
RACE_KEY_COLUMNS = ["season", "round", "page_offset"]
SEASON_KEY_COLUMNS = ["season", "page_offset"]


def get_page_offset(page):
    """Return MRData.offset of an API page as an int (the API sends it as text)."""
    try:
        return int(page["MRData"]["offset"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("API page has no valid MRData.offset") from error


def get_row_values(message, key_columns):
    """Values for build_insert_sql: the key columns, then the whole page as JSON."""
    values = {
        "season": message["season"],
        "round": message.get("round"),  # per-season messages have no round
        "page_offset": get_page_offset(message["page"]),
    }
    return [*(values[column] for column in key_columns), Json(message["page"])]


def get_api_topics():
    """(endpoint, topic, key columns) for every API topic, per-race ones first."""
    topics = [
        (endpoint, topic, RACE_KEY_COLUMNS) for endpoint, topic in KAFKA_API_TOPICS.items()
    ]
    topics += [
        (endpoint, topic, SEASON_KEY_COLUMNS)
        for endpoint, topic in KAFKA_API_SEASON_TOPICS.items()
    ]
    return topics


def consume_api_to_bronze():
    """Read the new messages of every API topic and store each one in its bronze table.

    The message is saved in the database before Kafka remembers that it was read. If the
    task crashes in between, the message is read again and the upsert replaces the same
    row, so nothing is lost and nothing is doubled.

    Returns {endpoint: number of messages stored}.
    """
    # A topic that does not exist yet would make the consumer fail.
    create_api_topics()

    counts = {}
    conn = get_connection()
    try:
        for endpoint, topic, key_columns in get_api_topics():
            insert_sql = build_insert_sql(BRONZE_API_TABLES[endpoint], key_columns)

            def on_message(message, insert_sql=insert_sql, key_columns=key_columns):
                try:
                    with conn.cursor() as cur:
                        cur.execute(insert_sql, get_row_values(message, key_columns))
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise

            counts[endpoint] = consume_messages(
                topic, KAFKA_API_BRONZE_CONSUMER_GROUP, on_message
            )
    finally:
        conn.close()

    log.info("Messages stored in API bronze: %s", counts)
    return counts