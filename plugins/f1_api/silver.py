"""API silver: raw API pages from bronze.api_* (jsonb) -> typed rows in silver.api_*.

Only NEW races go here: a race whose (year, round) is already in silver.csv_f1 is skipped
(its missing fields are filled into silver.csv_f1 by a separate step). Silver keeps the text
references of the API (driverId, ...); gold turns them into numeric ids.
"""
import logging

from config import (
    BRONZE_API_TABLES,
    JDBC_BATCH_SIZE,
    SILVER_API_COLUMNS,
    SILVER_API_KEYS,
    SILVER_API_TABLES,
    SILVER_TABLE,
)
from f1_shared.common import (
    count_table_rows,
    create_staging_table,
    drop_table,
    get_jdbc_options,
    get_spark_session,
    run_upsert,
)
from f1_shared.schema import check_builder_columns

log = logging.getLogger(__name__)

# Only the fields that silver needs. Every value in the API is text.
DRIVER_STANDINGS_SCHEMA = (
    "MRData STRUCT<StandingsTable: STRUCT<StandingsLists: ARRAY<STRUCT<"
    "DriverStandings: ARRAY<STRUCT<position: STRING, points: STRING, wins: STRING, "
    "Driver: STRUCT<driverId: STRING>>>>>>>"
)

CONSTRUCTOR_STANDINGS_SCHEMA = (
    "MRData STRUCT<StandingsTable: STRUCT<StandingsLists: ARRAY<STRUCT<"
    "ConstructorStandings: ARRAY<STRUCT<position: STRING, points: STRING, wins: STRING, "
    "Constructor: STRUCT<constructorId: STRING>>>>>>>"
)

LAPS_SCHEMA = (
    "MRData STRUCT<RaceTable: STRUCT<Races: ARRAY<STRUCT<"
    "Laps: ARRAY<STRUCT<number: STRING, "
    "Timings: ARRAY<STRUCT<driverId: STRING, position: STRING, time: STRING>>>>>>>>"
)

PITSTOPS_SCHEMA = (
    "MRData STRUCT<RaceTable: STRUCT<Races: ARRAY<STRUCT<"
    "PitStops: ARRAY<STRUCT<driverId: STRING, stop: STRING, lap: STRING, duration: STRING>>>>>>"
)

# Race, circuit and every result of the race. `date`, `time` and `long` are quoted because
# they are also SQL words. Race `time` and result `Time` are in different structs.
RESULTS_SCHEMA = (
    "MRData STRUCT<RaceTable: STRUCT<Races: ARRAY<STRUCT<"
    "raceName: STRING, `date`: STRING, `time`: STRING, "
    "Circuit: STRUCT<circuitId: STRING, circuitName: STRING, "
    "Location: STRUCT<lat: STRING, `long`: STRING, locality: STRING, country: STRING>>, "
    "Results: ARRAY<STRUCT<position: STRING, positionText: STRING, points: STRING, "
    "grid: STRING, laps: STRING, status: STRING, "
    "`Time`: STRUCT<millis: STRING>, "
    "FastestLap: STRUCT<rank: STRING, lap: STRING, `Time`: STRUCT<`time`: STRING>, "
    "AverageSpeed: STRUCT<speed: STRING>>, "
    "Driver: STRUCT<code: STRING, driverId: STRING, givenName: STRING, "
    "familyName: STRING, dateOfBirth: STRING, nationality: STRING>, "
    "Constructor: STRUCT<constructorId: STRING, name: STRING, nationality: STRING>>>>>>>"
)

# Only the dates of the sessions. Sprint weekends have no SecondPractice and ThirdPractice,
# so those fields are NULL there. `date` is quoted because it is also an SQL word.
RACES_SCHEMA = (
    "MRData STRUCT<RaceTable: STRUCT<Races: ARRAY<STRUCT<round: STRING, "
    "FirstPractice: STRUCT<`date`: STRING>, SecondPractice: STRUCT<`date`: STRING>, "
    "ThirdPractice: STRUCT<`date`: STRING>, Qualifying: STRUCT<`date`: STRING>, "
    "Sprint: STRUCT<`date`: STRING>>>>>"
)

UTC_SUFFIX = "Z"  # the API writes the race time in UTC, e.g. '15:00:00Z'

# The API calls a driver who finished one or more laps behind "Lapped"; silver.csv_f1 writes
# the number of laps: "+1 Lap", "+2 Laps". The API status is changed to the CSV form, so a
# lapped driver is the same status in both silvers (and in gold). Like in the CSV, a lapped
# driver has no milliseconds.
API_LAPPED_STATUS = "Lapped"

MILLISECONDS_PER_SECOND = 1000
MILLISECONDS_PER_MINUTE = 60 * MILLISECONDS_PER_SECOND
MILLISECONDS_PER_HOUR = 60 * MILLISECONDS_PER_MINUTE


def time_to_ms(text_col):
    # '1:35.123' -> 95123, '22.456' -> 22456, '1:02:03.500' -> 3723500, NULL stays NULL.
    # An empty text ('') is also NULL: the API sends an empty duration for some pit stops, and
    # Spark 4 stops with an error when it casts '' to a number.
    # when() is lazy, so element_at runs only if that part of the time exists
    # (Spark 4 stops with an error on an index outside of the array).
    from pyspark.sql import functions as F

    text_col = F.when(F.length(F.trim(text_col)) > 0, text_col)
    parts = F.split(text_col, ":")
    count = F.size(parts)
    seconds = F.element_at(parts, -1).cast("decimal(10,3)")
    minutes = F.when(count >= 2, F.element_at(parts, -2).cast("int")).otherwise(F.lit(0))
    hours = F.when(count >= 3, F.element_at(parts, -3).cast("int")).otherwise(F.lit(0))
    return (
        hours * MILLISECONDS_PER_HOUR
        + minutes * MILLISECONDS_PER_MINUTE
        + seconds * MILLISECONDS_PER_SECOND
    ).cast("int")


def build_driver_standings(bronze_df):
    # One bronze row is one API page: StandingsLists[0].DriverStandings is the list of drivers.
    from pyspark.sql import functions as F

    pages = bronze_df.select(
        F.col("season").alias("year"),
        "round",
        F.from_json(F.col("payload"), DRIVER_STANDINGS_SCHEMA).alias("page"),
    )
    lists = pages.select(
        "year",
        "round",
        F.explode("page.MRData.StandingsTable.StandingsLists").alias("standings_list"),
    )
    drivers = lists.select(
        "year",
        "round",
        F.explode("standings_list.DriverStandings").alias("d"),
    )
    return drivers.select(
        "year",
        "round",
        F.col("d.Driver.driverId").alias("driverref"),
        F.col("d.points").cast("decimal(5,1)").alias("points"),
        F.col("d.position").cast("int").alias("position"),
        F.col("d.wins").cast("int").alias("wins"),
    )


def build_constructor_standings(bronze_df):
    # Same as the driver standings, but the list is ConstructorStandings.
    from pyspark.sql import functions as F

    pages = bronze_df.select(
        F.col("season").alias("year"),
        "round",
        F.from_json(F.col("payload"), CONSTRUCTOR_STANDINGS_SCHEMA).alias("page"),
    )
    lists = pages.select(
        "year",
        "round",
        F.explode("page.MRData.StandingsTable.StandingsLists").alias("standings_list"),
    )
    constructors = lists.select(
        "year",
        "round",
        F.explode("standings_list.ConstructorStandings").alias("c"),
    )
    return constructors.select(
        "year",
        "round",
        F.col("c.Constructor.constructorId").alias("constructorref"),
        F.col("c.points").cast("decimal(5,1)").alias("points"),
        F.col("c.position").cast("int").alias("position"),
        F.col("c.wins").cast("int").alias("wins"),
    )


def build_laps(bronze_df):
    # Races[].Laps[] is a list of laps, each with Timings[] (one timing per driver).
    from pyspark.sql import functions as F

    pages = bronze_df.select(
        F.col("season").alias("year"),
        "round",
        F.from_json(F.col("payload"), LAPS_SCHEMA).alias("page"),
    )
    races = pages.select(
        "year", "round", F.explode("page.MRData.RaceTable.Races").alias("race")
    )
    laps = races.select("year", "round", F.explode("race.Laps").alias("lap_row"))
    timings = laps.select(
        "year",
        "round",
        F.col("lap_row.number").cast("int").alias("lap"),
        F.explode("lap_row.Timings").alias("t"),
    )
    return timings.select(
        "year",
        "round",
        F.col("t.driverId").alias("driverref"),
        "lap",
        F.col("t.position").cast("int").alias("position_laptimes"),
        time_to_ms(F.col("t.time")).alias("milliseconds_laptimes"),
    )


def build_pitstops(bronze_df):
    # Races[].PitStops[] is a flat list: one element is one pit stop.
    from pyspark.sql import functions as F

    pages = bronze_df.select(
        F.col("season").alias("year"),
        "round",
        F.from_json(F.col("payload"), PITSTOPS_SCHEMA).alias("page"),
    )
    races = pages.select(
        "year", "round", F.explode("page.MRData.RaceTable.Races").alias("race")
    )
    stops = races.select("year", "round", F.explode("race.PitStops").alias("s"))
    return stops.select(
        "year",
        "round",
        F.col("s.driverId").alias("driverref"),
        F.col("s.stop").cast("int").alias("stop"),
        F.col("s.lap").cast("int").alias("lap_pitstops"),
        time_to_ms(F.col("s.duration")).alias("milliseconds_pitstops"),
    )


def build_results(bronze_df):
    # One row per driver in a race. Column names are the ones of silver.csv_f1 (name_x is the
    # race name, name_y the circuit name), so gold can read both silvers the same way.
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pages = bronze_df.select(
        F.col("season").alias("year"),
        "round",
        F.from_json(F.col("payload"), RESULTS_SCHEMA).alias("page"),
    )
    races = pages.select(
        "year", "round", F.explode("page.MRData.RaceTable.Races").alias("race")
    )
    results = races.select(
        "year", "round", "race", F.posexplode("race.Results").alias("pos", "r")
    )

    race_time = F.col("race.time")
    # The time is UTC with a trailing Z; anything else would be wrong in race_start_utc,
    # so stop (the same rule as in the Python version of this step).
    not_utc = race_time.isNotNull() & ~race_time.endswith(UTC_SUFFIX)
    # concat (not concat_ws) gives NULL if one part is missing, instead of midnight.
    start_text = F.concat(
        F.col("race.date"), F.lit(" "), F.regexp_replace(race_time, f"{UTC_SUFFIX}$", "")
    )
    race_start_utc = F.when(not_utc, F.raise_error("Race time is not in UTC")).otherwise(
        F.to_timestamp(start_text)
    )
    # position is a number only for classified drivers; R, D, E, N... give NULL.
    position = F.when(
        F.col("r.positionText").rlike("^[0-9]+$"), F.col("r.position").cast("int")
    )

    # "Lapped" -> "+N Laps", N = laps of the leader minus laps of the driver. The leader has
    # the most laps in the race, so max(laps) over the race is the laps of the leader.
    laps = F.col("r.laps").cast("int")
    laps_behind = F.max(laps).over(Window.partitionBy("year", "round")) - laps
    lap_word = F.when(laps_behind == 1, F.lit("Lap")).otherwise(F.lit("Laps"))
    status = F.when(
        (F.col("r.status") == API_LAPPED_STATUS) & (laps_behind >= 1),
        F.concat(F.lit("+"), laps_behind.cast("string"), F.lit(" "), lap_word),
    ).otherwise(F.col("r.status"))

    # silver.csv_f1 has no time for a lapped driver in any year. The API time of a lapped
    # driver is the moment he crossed the line, not the time of the race, so it is dropped:
    # milliseconds then means the race time everywhere.
    milliseconds = F.when(F.col("r.status") == API_LAPPED_STATUS, F.lit(None).cast("int")).otherwise(
        F.col("r.Time.millis").cast("int")
    )

    return results.select(
        "year",
        "round",
        # race
        F.col("race.raceName").alias("name_x"),
        F.to_date(F.col("race.date")).alias("date"),
        race_start_utc.alias("race_start_utc"),
        # circuit (the API has no altitude)
        F.col("race.Circuit.circuitId").alias("circuitref"),
        F.col("race.Circuit.circuitName").alias("name_y"),
        F.col("race.Circuit.Location.locality").alias("location"),
        F.col("race.Circuit.Location.country").alias("country"),
        F.col("race.Circuit.Location.lat").cast("decimal(9,6)").alias("lat"),
        F.col("race.Circuit.Location.long").cast("decimal(9,6)").alias("lng"),
        # driver
        F.col("r.Driver.driverId").alias("driverref"),
        F.col("r.Driver.code").alias("code"),
        F.col("r.Driver.givenName").alias("forename"),
        F.col("r.Driver.familyName").alias("surname"),
        F.to_date(F.col("r.Driver.dateOfBirth")).alias("dob"),
        F.col("r.Driver.nationality").alias("nationality"),
        # constructor
        F.col("r.Constructor.constructorId").alias("constructorref"),
        F.col("r.Constructor.name").alias("name"),
        F.col("r.Constructor.nationality").alias("nationality_constructors"),
        # result; the API lists the drivers in finishing order, so positionorder is the place
        # in the list (pos starts at 0)
        F.col("r.positionText").alias("positiontext"),
        position.alias("position"),
        (F.col("pos") + 1).cast("int").alias("positionorder"),
        F.col("r.points").cast("decimal(4,1)").alias("points"),
        F.col("r.grid").cast("int").alias("grid"),
        F.col("r.laps").cast("int").alias("laps"),
        milliseconds.alias("milliseconds"),
        F.col("r.FastestLap.lap").cast("int").alias("fastestlap"),
        F.col("r.FastestLap.rank").cast("int").alias("rank"),
        time_to_ms(F.col("r.FastestLap.Time.time")).alias("fastestlaptime_ms"),
        F.col("r.FastestLap.AverageSpeed.speed").cast("decimal(6,3)").alias("fastestlapspeed"),
        status.alias("status"),
    )


def build_races(bronze_df):
    # One bronze row is one season page (bronze.api_races has no round column): every
    # element of Races[] is one race of the season.
    from pyspark.sql import functions as F

    pages = bronze_df.select(
        F.col("season").alias("year"),
        F.from_json(F.col("payload"), RACES_SCHEMA).alias("page"),
    )
    races = pages.select("year", F.explode("page.MRData.RaceTable.Races").alias("race"))
    return races.select(
        "year",
        F.col("race.round").cast("int").alias("round"),
        F.to_date(F.col("race.FirstPractice.date")).alias("fp1_date"),
        F.to_date(F.col("race.SecondPractice.date")).alias("fp2_date"),
        F.to_date(F.col("race.ThirdPractice.date")).alias("fp3_date"),
        F.to_date(F.col("race.Qualifying.date")).alias("quali_date"),
        F.to_date(F.col("race.Sprint.date")).alias("sprint_date"),
    )


# One builder per API endpoint; each returns the columns of its silver table.
SILVER_API_BUILDERS = {
    "driverstandings": build_driver_standings,
    "constructorstandings": build_constructor_standings,
    "laps": build_laps,
    "pitstops": build_pitstops,
    "results": build_results,
    "races": build_races,
}


def keep_new_races(spark, df):
    # A race is new if its (year, round) is not in silver.csv_f1 (left_anti keeps the rest).
    known_races = (
        spark.read.format("jdbc")
        .options(**get_jdbc_options())
        .option("query", f"SELECT DISTINCT year, round FROM {SILVER_TABLE}")
        .load()
    )
    return df.join(known_races, ["year", "round"], "left_anti")


def load_api_silver_table(endpoint: str) -> None:
    """Build one API silver table with Spark, then upsert it through a staging table."""
    bronze_table = BRONZE_API_TABLES[endpoint]
    target = SILVER_API_TABLES[endpoint]
    staging = f"{target}_staging"

    spark = get_spark_session(f"silver_api_{endpoint}")
    # race_start_utc is built from UTC text, so the session time zone is fixed to UTC.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        bronze_df = (
            spark.read.format("jdbc")
            .options(**get_jdbc_options())
            .option("dbtable", bronze_table)
            .load()
        )
        if count_table_rows(spark, bronze_table) == 0:
            raise ValueError(f"{bronze_table} is empty, {target} was not changed")

        df = SILVER_API_BUILDERS[endpoint](bronze_df)
        # The builder must make exactly the columns of SILVER_API_COLUMNS (only the names are
        # compared, so the dict values are not used). Spark is lazy: this reads only the plan.
        check_builder_columns(
            endpoint, df.columns, dict.fromkeys(SILVER_API_COLUMNS[endpoint])
        )
        # The same row can come from two pages; one upsert statement must not see a key twice.
        df = df.dropDuplicates(SILVER_API_KEYS[endpoint])
        df = keep_new_races(spark, df)
        expected_rows = df.count()
        if expected_rows == 0:
            # Bronze has only races that silver.csv_f1 already has: nothing new, not an error.
            log.info("%s: no new races, %s was not changed", endpoint, target)
            return

        create_staging_table(target, staging)
        try:
            (
                df.write.format("jdbc")
                .options(**get_jdbc_options())
                .option("dbtable", staging)
                .option("batchsize", JDBC_BATCH_SIZE)
                .mode("append")
                .save()
            )
            staging_rows = count_table_rows(spark, staging)
            log.info("%s: %s rows built, %s rows in staging", endpoint, expected_rows, staging_rows)
            if expected_rows != staging_rows:
                raise ValueError(
                    f"{endpoint}: row counts do not match: {expected_rows} vs {staging_rows}"
                )

            run_upsert(target, staging, df.columns, SILVER_API_KEYS[endpoint])
            log.info("%s: %s rows in %s", endpoint, count_table_rows(spark, target), target)
        finally:
            drop_table(staging)
    finally:
        spark.stop()


def load_api_silver() -> None:
    # The tables are independent, so the order does not matter.
    for endpoint in SILVER_API_BUILDERS:
        log.info("loading API silver table for: %s", endpoint)
        load_api_silver_table(endpoint)