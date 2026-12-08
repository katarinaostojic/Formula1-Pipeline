"""Producer for the API data: fetch the pages of a race (or a season) and send each page to its Kafka topic."""

import logging

from config import KAFKA_API_SEASON_TOPICS, KAFKA_API_TOPICS
from f1_api.client import fetch_all_pages
from f1_kafka.common import create_topic
from f1_kafka.producer import produce_messages

log = logging.getLogger(__name__)


def create_api_topics():
    """Create all API topics (per race and per season) if they do not exist yet."""
    for topic in [*KAFKA_API_TOPICS.values(), *KAFKA_API_SEASON_TOPICS.values()]:
        create_topic(topic)


def produce_race(season, round_):
    """Fetch laps, pit stops, results and both standings of one race and send every page
    to its topic.

    One message is one API page, as it came, with a little information about it:
        {"season": 2099, "round": 1, "endpoint": "laps", "page": {... API answer ...}}
    The message key is "<season>-<round>".

    All pages of an endpoint are fetched before anything is sent, so a failed request
    sends nothing for that endpoint. If a later endpoint fails, the earlier ones stay in
    Kafka; running the race again sends them again, which is harmless because the bronze
    tables are loaded with an upsert.

    Returns {endpoint: number of messages sent}.
    """
    sent = {}
    for endpoint, topic in KAFKA_API_TOPICS.items():
        pages = fetch_all_pages(f"{season}/{round_}/{endpoint}")
        messages = [
            {"season": season, "round": round_, "endpoint": endpoint, "page": page}
            for page in pages
        ]
        sent[endpoint] = produce_messages(topic, messages, key=f"{season}-{round_}")
        log.info("Race %s round %s: sent %d message(s) to %s", season, round_, sent[endpoint], topic)
    return sent


def produce_season(season, pages=None):
    """Send the data that exists once per season (the race calendar with the session
    dates) to its topic.

    `pages` are the API pages of the calendar (the answer of `<season>/races`). If the
    caller already has them, it passes them in, so the API is not asked twice; if not,
    they are fetched here.

    The message has no "round", because the answer covers all races of the season:
        {"season": 2099, "endpoint": "races", "page": {... API answer ...}}
    The message key is "<season>".

    Returns {endpoint: number of messages sent}.
    """
    sent = {}
    for endpoint, topic in KAFKA_API_SEASON_TOPICS.items():
        season_pages = pages if pages is not None else fetch_all_pages(f"{season}/{endpoint}")
        messages = [
            {"season": season, "endpoint": endpoint, "page": page} for page in season_pages
        ]
        sent[endpoint] = produce_messages(topic, messages, key=str(season))
        log.info("Season %s: sent %d message(s) to %s", season, sent[endpoint], topic)
    return sent


def produce_races(races):
    """Send several races. `races` is an iterable of (season, round) pairs.

    Creates the topics first. Returns {(season, round): {endpoint: messages sent}}.
    """
    create_api_topics()
    return {(season, round_): produce_race(season, round_) for season, round_ in races}


def produce_seasons(seasons):
    """Send the per-season data of several seasons. `seasons` is an iterable of years.

    Creates the topics first. Returns {season: {endpoint: messages sent}}.
    """
    create_api_topics()
    return {season: produce_season(season) for season in seasons}