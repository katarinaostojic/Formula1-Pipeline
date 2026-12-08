"""Weather bronze loader: ask Open-Meteo for the races that have no weather yet.

This is the first task of the weather flow. It runs after the gold dimensions exist, because
the coordinates of the circuit and the start of the race are read from gold.dim_circuit and
gold.dim_race.

1. A race needs weather if it has no row in bronze.api_weather.
2. For every such race, ask Open-Meteo for the weather of the race day (UTC), 24 hourly values.
3. Store the whole answer in bronze.api_weather, as it came. Choosing the hours of the race
   is not done here (that is the job of the gold table).

The row of a race is saved right after its request, so a task that stops in the middle keeps
what it has already stored. Running it again continues, because the races without weather
are looked up again and the insert is an upsert.

A race that fails (after all retries) is skipped and logged, and the next run tries it
again. The task fails only if it had races to load and none of them worked.
"""

import logging

import requests
from psycopg2.extras import Json

from config import BRONZE_WEATHER_TABLE
from f1_api.client import ApiError
from f1_shared.common import get_connection, build_insert_sql
from f1_weather.client import fetch_day_weather

log = logging.getLogger(__name__)

# Primary key of bronze.api_weather: one row per race.
WEATHER_KEY_COLUMNS = ["season", "round"]


def find_races_without_weather(conn, limit=None):
    """Races that have no row in bronze.api_weather: [(year, round, lat, lng, day), ...].

    `day` is the UTC date of the start of the race, the day we ask the weather for.
    The races come in order, the oldest first. `limit` is only for trying the task on a few races.
    """
    sql = (
        "SELECT r.year, r.round, c.lat, c.lng, (r.race_start_utc AT TIME ZONE 'UTC')::date\n"
        "FROM gold.dim_race r\n"
        "JOIN gold.dim_circuit c ON c.circuit_id = r.circuit_id\n"
        f"LEFT JOIN {BRONZE_WEATHER_TABLE} w ON w.season = r.year AND w.round = r.round\n"
        "WHERE w.season IS NULL\n"
        "ORDER BY r.year, r.round"
    )
    params = []
    if limit is not None:
        sql += "\nLIMIT %s"
        params.append(limit)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def load_weather_to_bronze(limit=None):
    """Fetch and store the weather of every race that has none. Returns {"stored": n, "failed": n}."""
    insert_sql = build_insert_sql(BRONZE_WEATHER_TABLE, WEATHER_KEY_COLUMNS)
    stored = 0
    failed = []

    conn = get_connection()
    try:
        races = find_races_without_weather(conn, limit)
        log.info("%d race(s) without weather", len(races))

        for year, round_, lat, lng, day in races:
            try:
                payload = fetch_day_weather(float(lat), float(lng), day)
            except (ApiError, requests.HTTPError) as error:
                log.warning("weather of %s round %s failed: %s", year, round_, error)
                failed.append((year, round_))
                continue

            try:
                with conn.cursor() as cur:
                    cur.execute(insert_sql, [year, round_, Json(payload)])
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            stored += 1
    finally:
        conn.close()

    log.info("Weather stored in bronze: %d, failed: %d %s", stored, len(failed), failed)
    if failed and not stored:
        raise ApiError(f"no weather could be loaded, {len(failed)} race(s) failed: {failed}")
    return {"stored": stored, "failed": len(failed)}