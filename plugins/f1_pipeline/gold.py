"""Gold layer: build the star schema tables from silver.csv_f1 and the API silver tables,
and upsert them into gold."""
import logging

from config import (
    DIM_DATE_START,
    GOLD_KEYS,
    GOLD_SCHEMA,
    GOLD_TABLES,
    JDBC_BATCH_SIZE,
    LAPPED_GROUP,
    LAPPED_STATUS_PATTERN,
    OTHER_STATUS_GROUP,
    RAIN_MIN_PRECIPITATION_MM,
    RED_FLAG_MIN_DRIVERS,
    RED_FLAG_PIT_STOP_MS,
    SILVER_API_TABLES,
    SILVER_TABLE,
    SILVER_WEATHER_TABLE,
    STATUS_GROUPS,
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


def latest_data_date(silver_df, api_dfs):
    # The latest date in the data: race dates and dates of birth, from both silver sources.
    # An empty API table gives no rows here, so with only CSV data the CSV decides.
    from pyspark.sql import functions as F

    results = api_dfs["results"]
    dates = (
        silver_df.select(F.col("date").alias("d"))
        .union(silver_df.select(F.col("dob").alias("d")))
        .union(results.select(F.col("date").alias("d")))
        .union(results.select(F.col("dob").alias("d")))
    )
    latest = dates.agg(F.max("d")).first()[0]
    if latest is None:
        raise ValueError("no dates in silver, dim_date cannot be built")
    return latest


def build_dim_date(spark, silver_df, api_dfs):
    # Not taken from silver: a calendar with one row per day. It starts at DIM_DATE_START
    # and ends on 31 December of the year of the latest date in the data, so the foreign
    # keys (race_date, dob) always find their day.
    from pyspark.sql import functions as F

    end_date = f"{latest_data_date(silver_df, api_dfs).year}-12-31"
    days = spark.sql(
        f"SELECT explode(sequence(to_date('{DIM_DATE_START}'), "
        f"to_date('{end_date}'), interval 1 day)) AS full_date"
    )
    return days.select(
        "full_date",
        F.year("full_date").alias("year"),
        F.month("full_date").alias("month"),
        F.dayofmonth("full_date").alias("day"),
        F.quarter("full_date").alias("quarter"),
        # ISO weekday: Monday = 1 ... Sunday = 7 (Spark weekday() is 0 for Monday)
        (F.weekday("full_date") + 1).alias("day_of_week"),
    )


def known_ids(spark, silver_df, silver_ref, silver_id, gold_table, gold_ref, gold_id):
    """(ref, id) pairs that already exist: from silver.csv_f1 and from the gold dimension.

    The gold dimension is included so that an entity that got a new ID in an earlier run
    (for example a driver who exists only in the API) keeps the same ID in every later run.
    """
    from pyspark.sql import functions as F

    def as_column(c):
        # a column name, or a ready Column expression (a race is found by year and round)
        return F.col(c) if isinstance(c, str) else c

    from_silver = silver_df.select(as_column(silver_ref).alias("ref"), as_column(silver_id).alias("id"))
    from_gold = read_table(spark, f"{GOLD_SCHEMA}.{gold_table}").select(
        as_column(gold_ref).alias("ref"), as_column(gold_id).alias("id")
    )
    return from_silver.union(from_gold).distinct()


def add_ids(entities, ref_col, id_col, known):
    """Add id_col to entities (one row per ref_col): the known ID, or max + 1 for a new one.

    New entities are numbered in the order of their ref, so the same new entities always get
    the same IDs. The window has no partition, but there are only a few new entities.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    max_id = known.agg(F.max("id")).first()[0] or 0
    known = known.withColumnRenamed("ref", ref_col).withColumnRenamed("id", id_col)

    old = entities.join(known, ref_col, "inner")
    new = entities.join(known, ref_col, "left_anti").withColumn(
        id_col, F.row_number().over(Window.orderBy(ref_col)) + F.lit(max_id)
    )
    return old.unionByName(new)


def gold_ids(spark, table, ref_col, id_col, ref_alias):
    """(ref, id) of a gold dimension. Facts only read the IDs: the dimensions are loaded first."""
    from pyspark.sql import functions as F

    return read_table(spark, f"{GOLD_SCHEMA}.{table}").select(
        F.col(ref_col).alias(ref_alias), id_col
    )


def gold_race_ids(spark):
    # race_id by (year, round), from gold.dim_race
    return read_table(spark, f"{GOLD_SCHEMA}.dim_race").select("year", "round", "race_id")


def only_new_races(api_df, silver_df):
    # Rows of races that silver.csv_f1 does not have (CSV is the source for the other races).
    return api_df.join(silver_df.select("year", "round").distinct(), ["year", "round"], "left_anti")


def build_dim_circuit(spark, silver_df, api_dfs):
    from pyspark.sql import functions as F

    from_csv = silver_df.select(
        silver_df.circuitid.alias("circuit_id"),
        silver_df.circuitref.alias("circuit_ref"),
        silver_df.name_y.alias("circuit_name"),
        "location",
        "country",
        "lat",
        "lng",
        "alt",
    ).distinct()

    # Circuits that are only in the API. The API has no altitude, so alt stays NULL.
    api_circuits = (
        api_dfs["results"]
        .select("circuitref", "name_y", "location", "country", "lat", "lng")
        .dropDuplicates(["circuitref"])
        .join(silver_df.select("circuitref").distinct(), "circuitref", "left_anti")
    )
    known = known_ids(
        spark, silver_df, "circuitref", "circuitid", "dim_circuit", "circuit_ref", "circuit_id"
    )
    api_circuits = add_ids(api_circuits, "circuitref", "circuit_id", known).select(
        "circuit_id",
        F.col("circuitref").alias("circuit_ref"),
        F.col("name_y").alias("circuit_name"),
        "location",
        "country",
        "lat",
        "lng",
        F.lit(None).cast("int").alias("alt"),
    )
    return from_csv.unionByName(api_circuits)


def build_dim_driver(spark, silver_df, api_dfs):
    from pyspark.sql import functions as F

    from_csv = silver_df.select(
        silver_df.driverid.alias("driver_id"),
        silver_df.driverref.alias("driver_ref"),
        "code",
        "forename",
        "surname",
        "dob",
        "nationality",
    ).distinct()

    # Drivers that are only in the API (their driverref is not in silver.csv_f1).
    api_drivers = (
        api_dfs["results"]
        .select("driverref", "code", "forename", "surname", "dob", "nationality")
        .dropDuplicates(["driverref"])
        .join(silver_df.select("driverref").distinct(), "driverref", "left_anti")
    )
    known = known_ids(
        spark, silver_df, "driverref", "driverid", "dim_driver", "driver_ref", "driver_id"
    )
    api_drivers = add_ids(api_drivers, "driverref", "driver_id", known).select(
        "driver_id",
        F.col("driverref").alias("driver_ref"),
        "code",
        "forename",
        "surname",
        "dob",
        "nationality",
    )
    return from_csv.unionByName(api_drivers)


def build_dim_constructor(spark, silver_df, api_dfs):
    from pyspark.sql import functions as F

    from_csv = silver_df.select(
        silver_df.constructorid.alias("constructor_id"),
        silver_df.constructorref.alias("constructor_ref"),
        "name",
        silver_df.nationality_constructors.alias("nationality"),
    ).distinct()

    # Constructors that are only in the API.
    api_constructors = (
        api_dfs["results"]
        .select("constructorref", "name", "nationality_constructors")
        .dropDuplicates(["constructorref"])
        .join(silver_df.select("constructorref").distinct(), "constructorref", "left_anti")
    )
    known = known_ids(
        spark, silver_df, "constructorref", "constructorid",
        "dim_constructor", "constructor_ref", "constructor_id",
    )
    api_constructors = add_ids(api_constructors, "constructorref", "constructor_id", known).select(
        "constructor_id",
        F.col("constructorref").alias("constructor_ref"),
        "name",
        F.col("nationality_constructors").alias("nationality"),
    )
    return from_csv.unionByName(api_constructors)


def build_dim_race(spark, silver_df, api_dfs):
    from pyspark.sql import functions as F

    # race_start_utc is already built in silver (date + time_races, UTC); it is a real
    # instant (timestamptz), so no time zone handling is needed here.
    from_csv = silver_df.select(
        silver_df.raceid.alias("race_id"),
        silver_df.circuitid.alias("circuit_id"),
        silver_df.date.alias("race_date"),
        "year",
        "round",
        silver_df.name_x.alias("race_name"),
        "race_start_utc",
        "fp1_date",
        "fp2_date",
        "fp3_date",
        "quali_date",
        "sprint_date",
    ).distinct()

    # A race is found by (year, round). The text 2023-13 is only used to number new races;
    # the zeros make the text sort in the same order as (year, round).
    race_ref = F.format_string("%04d-%02d", F.col("year"), F.col("round"))

    # Races that are only in the API: they have results, but (year, round) is not in CSV.
    api_races = (
        api_dfs["results"]
        .select("year", "round", "name_x", "date", "race_start_utc", "circuitref")
        .dropDuplicates(["year", "round"])
        .join(silver_df.select("year", "round").distinct(), ["year", "round"], "left_anti")
        .withColumn("race_ref", race_ref)
    )
    known_races = known_ids(spark, silver_df, race_ref, "raceid", "dim_race", race_ref, "race_id")
    api_races = add_ids(api_races, "race_ref", "race_id", known_races)

    # The circuit ID by circuitref (dim_circuit is loaded before dim_race, so a circuit that
    # is new in the API is already there).
    circuits = (
        known_ids(spark, silver_df, "circuitref", "circuitid", "dim_circuit", "circuit_ref", "circuit_id")
        .withColumnRenamed("ref", "circuitref")
        .withColumnRenamed("id", "circuit_id")
    )
    # Session dates come from the API races topic; a race without them keeps NULL.
    sessions = api_dfs["races"].select(
        "year", "round", "fp1_date", "fp2_date", "fp3_date", "quali_date", "sprint_date"
    )
    api_races = (
        api_races.join(circuits, "circuitref", "left")
        .join(sessions, ["year", "round"], "left")
        .select(
            "race_id",
            "circuit_id",
            F.col("date").alias("race_date"),
            "year",
            "round",
            F.col("name_x").alias("race_name"),
            "race_start_utc",
            "fp1_date",
            "fp2_date",
            "fp3_date",
            "quali_date",
            "sprint_date",
        )
    )
    return from_csv.unionByName(api_races)


def status_to_group_lookup() -> dict:
    # STATUS_GROUPS is written as group -> statuses (easy to read); the join needs
    # status -> group. A status listed in two groups would be a mistake in the config.
    lookup = {}
    for group, statuses in STATUS_GROUPS.items():
        for status in statuses:
            if status in lookup:
                raise ValueError(f"Status listed in two groups: {status}")
            lookup[status] = group
    return lookup


def build_dim_status(spark, silver_df, api_dfs):
    from pyspark.sql import functions as F

    csv_statuses = silver_df.select(silver_df.statusid.alias("status_id"), "status").distinct()

    # Statuses that are only in the API (the text is the key, the API has no status ID).
    api_statuses = (
        api_dfs["results"]
        .select("status")
        .distinct()
        .join(silver_df.select("status").distinct(), "status", "left_anti")
    )
    known = known_ids(spark, silver_df, "status", "statusid", "dim_status", "status", "status_id")
    api_statuses = add_ids(api_statuses, "status", "status_id", known).select("status_id", "status")
    statuses = csv_statuses.unionByName(api_statuses)

    # Small lookup table (status, mapped_group) that is joined to the statuses.
    lookup = spark.createDataFrame(
        list(status_to_group_lookup().items()), ["status", "mapped_group"]
    )

    joined = statuses.join(lookup, "status", "left")
    is_lapped = F.col("status").rlike(LAPPED_STATUS_PATTERN)

    # '+N Lap(s)' is matched by a rule; other statuses come from the lookup;
    # a status that is in neither gets the group 'Other' (it is never dropped).
    group = F.when(is_lapped, F.lit(LAPPED_GROUP)).otherwise(
        F.coalesce(F.col("mapped_group"), F.lit(OTHER_STATUS_GROUP))
    )

    # Statuses missing from the config. 'Other' is also a normal group in the config
    # (Mechanical, Technical, Retired), so the warning cannot look at the group name.
    # Only a few rows (one per status), so collecting them to the driver is fine.
    unmapped = [
        row["status"]
        for row in joined.filter(~is_lapped & F.col("mapped_group").isNull()).collect()
    ]
    if unmapped:
        log.warning("statuses not in STATUS_GROUPS (loaded as '%s'): %s", OTHER_STATUS_GROUP, unmapped)

    return joined.select("status_id", "status", group.alias("status_group"))


def build_fact_race_result(spark, silver_df, api_dfs):
    # One row per driver per race; silver repeats it for every lap and pit stop.
    from_csv = silver_df.select(
        silver_df.raceid.alias("race_id"),
        silver_df.driverid.alias("driver_id"),
        silver_df.constructorid.alias("constructor_id"),
        silver_df.statusid.alias("status_id"),
        "grid",
        "position",
        silver_df.positiontext.alias("position_text"),
        silver_df.positionorder.alias("position_order"),
        "points",
        "laps",
        "milliseconds",
        silver_df.fastestlap.alias("fastest_lap"),
        "rank",
        silver_df.fastestlaptime_ms.alias("fastest_lap_time_ms"),
        silver_df.fastestlapspeed.alias("fastest_lap_speed"),
    ).distinct()

    # Races that are only in the API. The IDs are read from the gold dimensions; a left join
    # keeps every row, and a missing ID stops the load (the gold column is NOT NULL).
    api_results = (
        only_new_races(api_dfs["results"], silver_df)
        .join(gold_race_ids(spark), ["year", "round"], "left")
        .join(gold_ids(spark, "dim_driver", "driver_ref", "driver_id", "driverref"), "driverref", "left")
        .join(
            gold_ids(spark, "dim_constructor", "constructor_ref", "constructor_id", "constructorref"),
            "constructorref",
            "left",
        )
        .join(gold_ids(spark, "dim_status", "status", "status_id", "status"), "status", "left")
    )
    from_api = api_results.select(
        "race_id",
        "driver_id",
        "constructor_id",
        "status_id",
        "grid",
        "position",
        api_results.positiontext.alias("position_text"),
        api_results.positionorder.alias("position_order"),
        "points",
        "laps",
        "milliseconds",
        api_results.fastestlap.alias("fastest_lap"),
        "rank",
        api_results.fastestlaptime_ms.alias("fastest_lap_time_ms"),
        api_results.fastestlapspeed.alias("fastest_lap_speed"),
    )
    return from_csv.unionByName(from_api)


def build_fact_driver_standings(spark, silver_df, api_dfs):
    # Championship state of a driver after a race (kept from the source, not computed).
    from_csv = silver_df.select(
        silver_df.raceid.alias("race_id"),
        silver_df.driverid.alias("driver_id"),
        silver_df.points_driverstandings.alias("points"),
        silver_df.position_driverstandings.alias("position"),
        "wins",
    ).distinct()

    api_standings = (
        only_new_races(api_dfs["driverstandings"], silver_df)
        .join(gold_race_ids(spark), ["year", "round"], "left")
        .join(gold_ids(spark, "dim_driver", "driver_ref", "driver_id", "driverref"), "driverref", "left")
    )
    return from_csv.unionByName(api_standings.select("race_id", "driver_id", "points", "position", "wins"))


def build_fact_constructor_standings(spark, silver_df, api_dfs):
    # A constructor has two drivers, so silver repeats its standings for both; distinct
    # leaves one row per (race, constructor). Without distinct the key would be duplicated.
    from_csv = silver_df.select(
        silver_df.raceid.alias("race_id"),
        silver_df.constructorid.alias("constructor_id"),
        silver_df.points_constructorstandings.alias("points"),
        silver_df.position_constructorstandings.alias("position"),
        silver_df.wins_constructorstandings.alias("wins"),
    ).distinct()

    api_standings = (
        only_new_races(api_dfs["constructorstandings"], silver_df)
        .join(gold_race_ids(spark), ["year", "round"], "left")
        .join(
            gold_ids(spark, "dim_constructor", "constructor_ref", "constructor_id", "constructorref"),
            "constructorref",
            "left",
        )
    )
    return from_csv.unionByName(
        api_standings.select("race_id", "constructor_id", "points", "position", "wins")
    )


def build_fact_lap_time(spark, silver_df, api_dfs):
    # One row per lap of one driver; silver repeats each lap for every pit stop.
    from_csv = silver_df.select(
        silver_df.raceid.alias("race_id"),
        silver_df.driverid.alias("driver_id"),
        "lap",
        silver_df.position_laptimes.alias("position"),
        silver_df.milliseconds_laptimes.alias("milliseconds"),
    ).distinct()

    api_laps = (
        only_new_races(api_dfs["laps"], silver_df)
        .join(gold_race_ids(spark), ["year", "round"], "left")
        .join(gold_ids(spark, "dim_driver", "driver_ref", "driver_id", "driverref"), "driverref", "left")
    )
    from_api = api_laps.select(
        "race_id",
        "driver_id",
        "lap",
        api_laps.position_laptimes.alias("position"),
        api_laps.milliseconds_laptimes.alias("milliseconds"),
    )
    return from_csv.unionByName(from_api)


def build_fact_pit_stop(spark, silver_df, api_dfs):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # One row per pit stop; silver repeats each stop for every lap.
    from_csv = silver_df.select(
        silver_df.raceid.alias("race_id"),
        silver_df.driverid.alias("driver_id"),
        "stop",
        silver_df.lap_pitstops.alias("lap"),
        silver_df.milliseconds_pitstops.alias("duration_ms"),
    ).distinct()

    api_stops = (
        only_new_races(api_dfs["pitstops"], silver_df)
        .join(gold_race_ids(spark), ["year", "round"], "left")
        .join(gold_ids(spark, "dim_driver", "driver_ref", "driver_id", "driverref"), "driverref", "left")
    )
    from_api = api_stops.select(
        "race_id",
        "driver_id",
        "stop",
        api_stops.lap_pitstops.alias("lap"),
        api_stops.milliseconds_pitstops.alias("duration_ms"),
    )
    # The red flag rule counts per race, so it runs on CSV and API stops together.
    stops = from_csv.unionByName(from_api)

    # is_red_flag: a long stop in a race where many different drivers have a long stop.
    # collect_set + size counts distinct drivers (a window does not allow count distinct);
    # when() without otherwise() gives NULL for short stops and collect_set skips NULLs.
    is_long = F.coalesce(F.col("duration_ms") >= RED_FLAG_PIT_STOP_MS, F.lit(False))
    race_window = Window.partitionBy("race_id")
    drivers_with_long_stop = F.size(
        F.collect_set(F.when(is_long, F.col("driver_id"))).over(race_window)
    )
    return stops.withColumn(
        "is_red_flag", is_long & (drivers_with_long_stop >= RED_FLAG_MIN_DRIVERS)
    )

SECONDS_PER_HOUR = 3600


def build_fact_race_weather(spark, silver_df, api_dfs):
    # One row per race: the weather during the race. The race lasts from race_start_utc to
    # the start + the time of the winner (the time includes red flag stops). The values of an
    # hour in silver.weather belong to the hour that ENDS at hour_utc (precipitation and gusts
    # are for the preceding hour), so an hour overlaps the race if hour_utc > start and
    # hour_utc - 1 hour < end. Times are compared as seconds since 1970.
    from pyspark.sql import functions as F

    weather = read_table(spark, SILVER_WEATHER_TABLE)
    races = read_table(spark, f"{GOLD_SCHEMA}.dim_race").select(
        "race_id", "year", "round", "race_start_utc"
    )
    winners = (
        read_table(spark, f"{GOLD_SCHEMA}.fact_race_result")
        .filter((F.col("position") == 1) & F.col("milliseconds").isNotNull())
        .select("race_id", "milliseconds")
    )

    start = F.col("race_start_utc").cast("long")
    end = start + F.col("milliseconds") / 1000
    hour = F.col("hour_utc").cast("long")
    race_hours = (
        weather.join(races, ["year", "round"])
        .join(winners, "race_id")
        .filter((hour > start) & (hour - SECONDS_PER_HOUR < end))
    )
    return race_hours.groupBy("race_id").agg(
        F.count(F.lit(1)).cast("int").alias("hours"),
        F.round(F.avg("temperature_c"), 1).cast("decimal(4,1)").alias("avg_temperature_c"),
        F.round(F.avg("humidity_pct"), 1).cast("decimal(4,1)").alias("avg_humidity_pct"),
        F.sum("precipitation_mm").cast("decimal(5,1)").alias("total_precipitation_mm"),
        F.round(F.avg("wind_speed_kmh"), 1).cast("decimal(5,1)").alias("avg_wind_speed_kmh"),
        F.max("wind_gust_kmh").cast("decimal(5,1)").alias("max_wind_gust_kmh"),
    ).withColumn("is_rain", F.col("total_precipitation_mm") >= RAIN_MIN_PRECIPITATION_MM)

# One builder per gold table. Each builder returns a DataFrame whose column names are
# the column names of the gold table. The order inside each dictionary is the load order.
# Dimensions are loaded before fact tables (foreign keys need the referenced rows to exist),
# so the DAG can run them as two tasks.
GOLD_DIMENSION_BUILDERS = {
    "dim_date": build_dim_date,
    "dim_circuit": build_dim_circuit,
    "dim_driver": build_dim_driver,
    "dim_constructor": build_dim_constructor,
    "dim_status": build_dim_status,
    "dim_race": build_dim_race,
}

GOLD_FACT_BUILDERS = {
    "fact_race_result": build_fact_race_result,
    "fact_driver_standings": build_fact_driver_standings,
    "fact_constructor_standings": build_fact_constructor_standings,
    "fact_lap_time": build_fact_lap_time,
    "fact_pit_stop": build_fact_pit_stop,
}

# All builders in load order (dimensions first); load_gold_table looks the table up here.
# The weather fact is not in GOLD_FACT_BUILDERS: it needs silver.weather, which the weather flow
# loads after the gold facts, so it has its own load function (load_gold_weather).
GOLD_BUILDERS = {
    **GOLD_DIMENSION_BUILDERS,
    **GOLD_FACT_BUILDERS,
    "fact_race_weather": build_fact_race_weather,
}


def read_table(spark, table: str):
    return (
        spark.read.format("jdbc")
        .options(**get_jdbc_options())
        .option("dbtable", table)
        .load()
    )


def load_gold_table(table: str) -> None:
    """Build one gold table with Spark, then upsert it through a temporary staging table."""
    build = GOLD_BUILDERS[table]
    gold_table = GOLD_TABLES[table]
    target = f"{GOLD_SCHEMA}.{table}"
    staging = f"{GOLD_SCHEMA}.{table}_staging"

    spark = get_spark_session(f"gold_load_{table}")

    try:
        # The gold table is checked against GOLD_TABLES, and silver against the expected
        # columns and types, in the task check_gold, before this load.
        silver_df = read_table(spark, SILVER_TABLE)
        # The API silver tables always exist (check_gold) but may be empty: the API is optional.
        api_dfs = {
            endpoint: read_table(spark, table) for endpoint, table in SILVER_API_TABLES.items()
        }

        df = build(spark, silver_df, api_dfs)

        # The builder must make exactly the columns of GOLD_TABLES. Spark is lazy, so
        # df.columns only reads the plan and costs nothing; this stops before the expensive
        # count() or the write to staging.
        check_builder_columns(table, df.columns, gold_table["columns"])

        expected_rows = df.count()

        # Staging exists only while this table is loaded; it is dropped even on error.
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
            log.info("%s: %s rows built, %s rows in staging", table, expected_rows, staging_rows)
            # An empty staging table means that something went wrong: stop before the upsert.
            if staging_rows == 0:
                raise ValueError(f"{staging} is empty, {target} was not changed")
            if expected_rows != staging_rows:
                raise ValueError(
                    f"{table}: row counts do not match: {expected_rows} vs {staging_rows}"
                )

            run_upsert(target, staging, df.columns, GOLD_KEYS[table])
            log.info("%s: %s rows in %s", table, count_table_rows(spark, target), target)
        finally:
            drop_table(staging)
    finally:
        spark.stop()


def load_gold_tables(tables) -> None:
    # Load the given tables one after another, in the order they are listed.
    for table in tables:
        log.info("loading gold table: %s", table)
        load_gold_table(table)


def load_gold_dimensions() -> None:
    # Dimensions first: fact tables have foreign keys that point to them.
    load_gold_tables(GOLD_DIMENSION_BUILDERS)


def load_gold_facts() -> None:
    load_gold_tables(GOLD_FACT_BUILDERS)

def load_gold_weather() -> None:
    # After the weather silver load: it needs silver.weather and the gold race tables.
    load_gold_tables(["fact_race_weather"])