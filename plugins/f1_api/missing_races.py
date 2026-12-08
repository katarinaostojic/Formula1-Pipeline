"""Find the races that the API has but the database does not, and send them to Kafka.

This is the first task of the API flow. It replaces running produce_races by hand:

1. Seasons: from the first year in silver.csv_f1 up to the current year.
2. For every season, ask the API for the race calendar (one request per season).
3. A race is missing if it has already been driven and it is neither in silver.csv_f1 nor in
   bronze.api_results. The CSV stays the source for the races it has, and a race that is
   already in bronze is not fetched again.
4. Send the calendar of every season (bronze.api_races, needed for the session dates and for
   silver.api_races) and every missing race to Kafka. The bronze loader picks them up next.
   The calendar pages of step 2 are the ones that are sent, so the API is asked once per season.

A race that fails stops the task; the races sent before it stay in Kafka. Running the task
again continues, because the missing races are looked up again and the bronze loads are
upserts, so nothing is duplicated. The first run loads many races and can take long (every
race is several requests with a pause between them); later runs only find the new races.
"""
import logging
from datetime import date

from config import BRONZE_API_TABLES, SILVER_TABLE
from f1_api.client import fetch_all_pages
from f1_api.producer import create_api_topics, produce_races, produce_season
from f1_shared.common import get_connection

log = logging.getLogger(__name__)

RESULTS_TABLE = BRONZE_API_TABLES["results"]


def load_known_races() -> tuple[int, set[tuple[int, int]]]:
    """Return the first year of silver.csv_f1 and the set of (year, round) that we already have.

    A race is known if it is in silver.csv_f1 or in bronze.api_results.
    """
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT min(year) FROM {SILVER_TABLE}")
            first_year = cur.fetchone()[0]
            if first_year is None:
                raise ValueError(f"{SILVER_TABLE} is empty, so the first season is unknown")
            cur.execute(
                f"SELECT DISTINCT year, round FROM {SILVER_TABLE} "
                f"UNION SELECT season, round FROM {RESULTS_TABLE}"
            )
            known = {(year, round_) for year, round_ in cur.fetchall()}
    finally:
        conn.close()
    return first_year, known


def fetch_season_pages(seasons) -> dict[int, list]:
    """Ask the API for the race calendar of every season: {season: [API page, ...]}."""
    return {season: fetch_all_pages(f"{season}/races") for season in seasons}


def calendar_from_pages(season_pages) -> dict[int, list[tuple[int, date]]]:
    """Read the calendar from the API pages: {season: [(round, date of the race), ...]}."""
    calendar = {}
    for season, pages in season_pages.items():
        calendar[season] = [
            (int(race["round"]), date.fromisoformat(race["date"]))
            for page in pages
            for race in page["MRData"]["RaceTable"]["Races"]
        ]
    return calendar


def missing_races(calendar, known, today: date) -> list[tuple[int, int]]:
    """Races of the calendar that are already driven and not known yet, in order.

    A race of today is not taken: its results may not be in the API yet.
    """
    return sorted(
        (season, round_)
        for season, races in calendar.items()
        for round_, race_date in races
        if race_date < today and (season, round_) not in known
    )


def produce_missing_races() -> None:
    """Send the calendar of every season and every missing race to Kafka."""
    today = date.today()
    first_year, known = load_known_races()
    seasons = list(range(first_year, today.year + 1))

    season_pages = fetch_season_pages(seasons)
    missing = missing_races(calendar_from_pages(season_pages), known, today)
    log.info("seasons %s-%s: %d race(s) to load", seasons[0], seasons[-1], len(missing))

    create_api_topics()
    for season in seasons:
        produce_season(season, season_pages[season])
    produce_races(missing)
    log.info("sent %d race(s): %s", len(missing), missing)