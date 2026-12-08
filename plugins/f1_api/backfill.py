"""Back-fill of silver.csv_f1 from the API: the data that CSV does not have.

Two things are filled, both with one plain SQL UPDATE over data that is already in the database
(no staging table, no Spark). Each UPDATE finds the rows of silver.csv_f1 that match the API row
and writes the new values only where the column is still empty (COALESCE). A value that is
already there is never changed.

1. Session dates (fp1, fp2, fp3, quali, sprint). CSV has them only from 2021, the API has them
   for the older seasons too. Source: bronze.api_races (one page per season, jsonb). Match: year
   and round.
2. Fastest lap (lap, rank, time, speed). Some races of the CSV do not have it at all. Source:
   bronze.api_results (jsonb). Match: year, round and driver. Races that are not in bronze yet
   are simply not filled: they have to be loaded from the API first.

The CSV load rewrites every column of silver.csv_f1, so a new CSV load makes these values empty
again. That is why this step runs after the CSV silver load on every run of the DAG. Running it
twice gives the same result.
"""
import logging

from config import BRONZE_API_TABLES, SILVER_TABLE
from f1_shared.common import get_connection
from f1_shared.schema import check_table_exists, check_write_columns

log = logging.getLogger(__name__)

# silver column -> name of the session in the API (Races[].<name>.date)
SESSION_DATE_SOURCES = {
    "fp1_date": "FirstPractice",
    "fp2_date": "SecondPractice",
    "fp3_date": "ThirdPractice",
    "quali_date": "Qualifying",
    "sprint_date": "Sprint",
}
FASTEST_LAP_COLUMNS = ["fastestlap", "rank", "fastestlaptime_ms", "fastestlapspeed"]
KEY_COLUMNS = ["year", "round"]
DRIVER_COLUMN = "driverref"
BACKFILL_COLUMNS = (
    KEY_COLUMNS + [DRIVER_COLUMN] + list(SESSION_DATE_SOURCES) + FASTEST_LAP_COLUMNS
)
RACES_TABLE = BRONZE_API_TABLES["races"]
RESULTS_TABLE = BRONZE_API_TABLES["results"]

# "1:22.497" -> 82497 and "59.999" -> 59999; anything else stays NULL.
_FASTEST_TIME = "res -> 'FastestLap' -> 'Time' ->> 'time'"
_MILLISECONDS_SQL = (
    f"CASE\n"
    f"            WHEN {_FASTEST_TIME} ~ '^\\d+:\\d{{2}}\\.\\d+$' THEN\n"
    f"                (split_part({_FASTEST_TIME}, ':', 1)::int * 60000\n"
    f"                 + round(split_part({_FASTEST_TIME}, ':', 2)::numeric * 1000))::int\n"
    f"            WHEN {_FASTEST_TIME} ~ '^\\d{{1,2}}\\.\\d+$' THEN\n"
    f"                round(({_FASTEST_TIME})::numeric * 1000)::int\n"
    f"        END"
)


def _build_update(set_columns: list[str], key_columns: list[str], source_select: str) -> str:
    """UPDATE silver.csv_f1 from a sub-select: fills only the NULL columns of matching rows."""
    set_list = ",\n    ".join(f"{c} = COALESCE(c.{c}, s.{c})" for c in set_columns)
    join = " AND ".join(f"c.{c} = s.{c}" for c in key_columns)
    # Rows that have nothing to fill are not touched at all.
    something_to_fill = "\n    OR ".join(
        f"(c.{c} IS NULL AND s.{c} IS NOT NULL)" for c in set_columns
    )
    return (
        f"UPDATE {SILVER_TABLE} AS c\n"
        f"SET {set_list}\n"
        f"FROM (\n{source_select}\n) AS s\n"
        f"WHERE {join}\n"
        f"  AND (\n    {something_to_fill}\n  )"
    )


def build_session_dates_sql() -> str:
    """UPDATE silver.csv_f1 with the session dates from bronze.api_races."""
    api_dates = ",\n        ".join(
        f"(r -> '{session}' ->> 'date')::date AS {column}"
        for column, session in SESSION_DATE_SOURCES.items()
    )
    source = (
        f"    SELECT b.season AS year,\n"
        f"        (r ->> 'round')::int AS round,\n"
        f"        {api_dates}\n"
        f"    FROM {RACES_TABLE} AS b,\n"
        f"        jsonb_array_elements(b.payload -> 'MRData' -> 'RaceTable' -> 'Races') AS r"
    )
    return _build_update(list(SESSION_DATE_SOURCES), KEY_COLUMNS, source)


def build_fastest_lap_sql() -> str:
    """UPDATE silver.csv_f1 with the fastest lap of each driver from bronze.api_results."""
    source = (
        f"    SELECT b.season AS year,\n"
        f"        (r ->> 'round')::int AS round,\n"
        f"        res -> 'Driver' ->> 'driverId' AS {DRIVER_COLUMN},\n"
        f"        (res -> 'FastestLap' ->> 'lap')::int AS fastestlap,\n"
        f"        (res -> 'FastestLap' ->> 'rank')::int AS rank,\n"
        f"        {_MILLISECONDS_SQL} AS fastestlaptime_ms,\n"
        f"        (res -> 'FastestLap' -> 'AverageSpeed' ->> 'speed')::numeric AS fastestlapspeed\n"
        f"    FROM {RESULTS_TABLE} AS b,\n"
        f"        jsonb_array_elements(b.payload -> 'MRData' -> 'RaceTable' -> 'Races') AS r,\n"
        f"        jsonb_array_elements(r -> 'Results') AS res"
    )
    return _build_update(FASTEST_LAP_COLUMNS, KEY_COLUMNS + [DRIVER_COLUMN], source)


def update_csv_silver() -> dict[str, int]:
    """Run both UPDATEs in one transaction; returns the number of rows changed by each."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {RACES_TABLE}")
            if cur.fetchone()[0] == 0:
                raise ValueError(f"{RACES_TABLE} is empty, {SILVER_TABLE} was not changed")
            cur.execute(build_session_dates_sql())
            dates = cur.rowcount
            cur.execute(build_fastest_lap_sql())
            fastest = cur.rowcount
        conn.commit()
        return {"session_dates": dates, "fastest_lap": fastest}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def backfill_csv_silver() -> None:
    """Fill the empty session dates and fastest laps of silver.csv_f1 from the API tables."""
    check_table_exists(RACES_TABLE)
    check_table_exists(RESULTS_TABLE)
    # Stop early if silver.csv_f1 lost one of the columns that the UPDATEs read or write.
    check_write_columns(SILVER_TABLE, BACKFILL_COLUMNS, "BACKFILL_COLUMNS")

    updated = update_csv_silver()
    log.info(
        "backfill: %s rows of %s got session dates (from %s), %s got the fastest lap (from %s)",
        updated["session_dates"], SILVER_TABLE, RACES_TABLE, updated["fastest_lap"], RESULTS_TABLE,
    )