"""Silver layer: clean bronze.csv_f1 and upsert it into silver.csv_f1."""
import logging

from config import (
    BRONZE_TABLE,
    JDBC_BATCH_SIZE,
    SILVER_COLUMNS,
    SILVER_KEY_COLUMNS,
    SILVER_STAGING_TABLE,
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

log = logging.getLogger(__name__)


def lap_time_to_ms(text_col):
    # '1:29.187' -> 89187, '23.275' -> 23275, NULL stays NULL
    from pyspark.sql import functions as F

    parts = F.split(text_col, ":")
    minutes = F.when(F.size(parts) == 2, parts[0].cast("int")).otherwise(F.lit(0))
    seconds = F.element_at(parts, -1).cast("decimal(6,3)")
    return (minutes * 60000 + seconds * 1000).cast("int")


def clean_bronze(df):
    # Bronze is all text: '\N' -> NULL first, then cast (Spark 4 is strict about types).
    from pyspark.sql import functions as F

    def null_if_missing(col):
        return F.when(col == "\\N", None).otherwise(col)

    cleaned = []
    for name, spark_type in SILVER_COLUMNS:
        if name == "fastestlaptime_ms":
            expr = lap_time_to_ms(null_if_missing(F.col("fastestlaptime")))
        elif name == "race_start_utc":
            # '2016-11-27' + '13:00:00' (both text in bronze, time is UTC) -> one instant.
            # concat (not concat_ws) gives NULL if one part is missing, instead of midnight.
            # The text is parsed in the Spark session time zone, which is UTC (see load_silver).
            expr = F.to_timestamp(
                F.concat(
                    null_if_missing(F.col("date")),
                    F.lit(" "),
                    null_if_missing(F.col("time_races")),
                )
            )
        else:
            expr = null_if_missing(F.col(name)).cast(spark_type)
            if name == "rank":
                # rank 0 means "no fastest lap", not the fastest lap
                expr = F.when(expr == 0, None).otherwise(expr)
        cleaned.append(expr.alias(name))

    return df.select(*cleaned)


def load_silver() -> None:
    """Clean bronze with Spark into a temporary staging table, then upsert it into silver."""
    spark = get_spark_session("silver_load")
    # race_start_utc is built from UTC text, so the session time zone is fixed to UTC
    # instead of depending on the default of the container.
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        bronze_df = (
            spark.read.format("jdbc")
            .options(**get_jdbc_options())
            .option("dbtable", BRONZE_TABLE)
            .load()
        )
        # The schema checks run in the task check_silver, before this load.
        silver_columns = [name for name, _ in SILVER_COLUMNS]
        clean_df = clean_bronze(bronze_df)
        bronze_rows = count_table_rows(spark, BRONZE_TABLE)

        # The staging table is created fresh for every load and dropped in finally.
        # Spark writes only the staging table (no keys); the upsert itself is plain SQL.
        # stringtype=unspecified lets Postgres convert text to its real column type (time).
        create_staging_table(SILVER_TABLE, SILVER_STAGING_TABLE)
        (
            clean_df.write.format("jdbc")
            .options(**get_jdbc_options())
            .option("dbtable", SILVER_STAGING_TABLE)
            .option("batchsize", JDBC_BATCH_SIZE)
            .option("stringtype", "unspecified")
            .mode("append")
            .save()
        )

        staging_rows = count_table_rows(spark, SILVER_STAGING_TABLE)
        log.info("bronze rows: %s, staging rows: %s", bronze_rows, staging_rows)
        # An empty staging table means that something went wrong: stop before the upsert.
        if staging_rows == 0:
            raise ValueError(f"{SILVER_STAGING_TABLE} is empty, {SILVER_TABLE} was not changed")
        if bronze_rows != staging_rows:
            raise ValueError(f"Row counts do not match: {bronze_rows} vs {staging_rows}")

        run_upsert(
            SILVER_TABLE,
            SILVER_STAGING_TABLE,
            silver_columns,
            SILVER_KEY_COLUMNS,
        )

        log.info("rows in %s: %s", SILVER_TABLE, count_table_rows(spark, SILVER_TABLE))
    finally:
        # DROP TABLE IF EXISTS is safe even if the staging table was never created.
        try:
            drop_table(SILVER_STAGING_TABLE)
        finally:
            spark.stop()