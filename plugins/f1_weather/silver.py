"""Weather silver: raw Open-Meteo answers from bronze.api_weather (jsonb) -> typed hourly rows
in silver.weather.

One bronze row is one race (the weather of the race day), so silver has one row per race and
hour (24 rows per race). Nothing is chosen here: which hours belong to the race is decided
in gold, where the start and the duration of the race are known.
"""
import logging

from config import (
    BRONZE_WEATHER_TABLE,
    JDBC_BATCH_SIZE,
    SILVER_WEATHER_COLUMNS,
    SILVER_WEATHER_KEYS,
    SILVER_WEATHER_TABLE,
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

# Only the hourly lists that silver needs. The lists have the same length: the first value of
# every list belongs to the first hour in `time`. `time` is quoted because it is also an SQL word.
WEATHER_SCHEMA = (
    "hourly STRUCT<`time`: ARRAY<STRING>, temperature_2m: ARRAY<DOUBLE>, "
    "relative_humidity_2m: ARRAY<DOUBLE>, precipitation: ARRAY<DOUBLE>, "
    "rain: ARRAY<DOUBLE>, wind_speed_10m: ARRAY<DOUBLE>, wind_gusts_10m: ARRAY<DOUBLE>>"
)

# The hours are written like 2023-08-27T14:00 (UTC, because the request asks for timezone=UTC).
HOUR_FORMAT = "yyyy-MM-dd'T'HH:mm"


def build_weather(bronze_df):
    # The lists of one answer are zipped, so that the n-th elements of all lists become one
    # struct, and then every struct becomes one row (one hour).
    from pyspark.sql import functions as F

    pages = bronze_df.select(
        F.col("season").alias("year"),
        "round",
        F.from_json(F.col("payload"), WEATHER_SCHEMA).alias("page"),
    )
    lists = pages.select(
        "year",
        "round",
        F.col("page.hourly.time").alias("time"),
        F.col("page.hourly.temperature_2m").alias("temperature"),
        F.col("page.hourly.relative_humidity_2m").alias("humidity"),
        F.col("page.hourly.precipitation").alias("precipitation"),
        F.col("page.hourly.rain").alias("rain"),
        F.col("page.hourly.wind_speed_10m").alias("wind_speed"),
        F.col("page.hourly.wind_gusts_10m").alias("wind_gust"),
    )
    hours = lists.select(
        "year",
        "round",
        F.explode(
            F.arrays_zip(
                "time", "temperature", "humidity", "precipitation", "rain", "wind_speed", "wind_gust"
            )
        ).alias("h"),
    )
    return hours.select(
        "year",
        "round",
        F.to_timestamp(F.col("h.time"), HOUR_FORMAT).alias("hour_utc"),
        F.col("h.temperature").cast("decimal(4,1)").alias("temperature_c"),
        F.col("h.humidity").cast("int").alias("humidity_pct"),
        F.col("h.precipitation").cast("decimal(5,1)").alias("precipitation_mm"),
        F.col("h.rain").cast("decimal(5,1)").alias("rain_mm"),
        F.col("h.wind_speed").cast("decimal(5,1)").alias("wind_speed_kmh"),
        F.col("h.wind_gust").cast("decimal(5,1)").alias("wind_gust_kmh"),
    )


def load_weather_silver() -> None:
    """Build silver.weather with Spark, then upsert it through a staging table."""
    target = SILVER_WEATHER_TABLE
    staging = f"{target}_staging"

    spark = get_spark_session("silver_weather")
    # The hours are UTC text, so the session time zone is fixed to UTC.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        bronze_df = (
            spark.read.format("jdbc")
            .options(**get_jdbc_options())
            .option("dbtable", BRONZE_WEATHER_TABLE)
            .load()
        )
        if count_table_rows(spark, BRONZE_WEATHER_TABLE) == 0:
            raise ValueError(f"{BRONZE_WEATHER_TABLE} is empty, {target} was not changed")

        df = build_weather(bronze_df)
        # The builder must make exactly the columns of SILVER_WEATHER_COLUMNS (only the names
        # are compared, so the dict values are not used). Spark is lazy: this reads only the plan.
        check_builder_columns("weather", df.columns, dict.fromkeys(SILVER_WEATHER_COLUMNS))
        # One upsert statement must not see a key twice.
        df = df.dropDuplicates(SILVER_WEATHER_KEYS)
        expected_rows = df.count()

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
            log.info("weather: %s rows built, %s rows in staging", expected_rows, staging_rows)
            if expected_rows != staging_rows:
                raise ValueError(f"weather: row counts do not match: {expected_rows} vs {staging_rows}")

            run_upsert(target, staging, df.columns, SILVER_WEATHER_KEYS)
            log.info("weather: %s rows in %s", count_table_rows(spark, target), target)
        finally:
            drop_table(staging)
    finally:
        spark.stop()