"""Bronze layer: load the source CSV into bronze.csv_f1 with Spark."""
import logging

from config import (
    BRONZE_STAGING_TABLE,
    BRONZE_TABLE,
    CSV_FILE_NAME,
    DATA_DIR,
    JDBC_BATCH_SIZE,
)
from f1_shared.common import (
    count_table_rows,
    drop_table,
    get_jdbc_options,
    get_spark_session,
    run_sql,
)

log = logging.getLogger(__name__)


def replace_table(target: str, staging: str) -> None:
    """Replace the target table with the staging table in one transaction.

    DROP and RENAME are sent as one statement string, so either both happen or neither:
    the target table is never missing, empty or half-loaded.
    """
    new_name = target.split(".")[1]  # RENAME TO takes a name without the schema
    run_sql(f"DROP TABLE IF EXISTS {target}; ALTER TABLE {staging} RENAME TO {new_name}")


def load_bronze_csv(file_name: str = CSV_FILE_NAME) -> None:
    """Load the source CSV as it is into bronze.csv_f1, through a staging table."""
    # Imported here so that parsing the DAG file does not import Spark
    from pyspark.sql import functions as F

    csv_path = DATA_DIR / file_name
    spark = get_spark_session("bronze_load")

    try:
        # All columns are read as strings, like in the bronze table
        df = spark.read.csv(str(csv_path), header=True)

        # Match the bronze table: unnamed first column -> csv_index, lower-case names
        df = df.toDF("csv_index", *[c.lower() for c in df.columns[1:]])

        # The CSV is loaded as it is: no column selection. The technical columns are added
        # to it: the file it came from and the time of the load.
        df = df.withColumn("source_file", F.lit(file_name)).withColumn(
            "ingested_at", F.current_timestamp()
        )

        csv_rows = df.count()

        # The CSV is written to a staging table first, so a failed write cannot leave
        # bronze.csv_f1 empty or half-loaded. Spark creates the staging table from the
        # columns of the CSV (all text), so it also follows a CSV with a new column.
        # A leftover from a failed run is dropped first.
        drop_table(BRONZE_STAGING_TABLE)
        try:
            (
                df.write.format("jdbc")
                .options(**get_jdbc_options())
                .option("dbtable", BRONZE_STAGING_TABLE)
                .option("batchsize", JDBC_BATCH_SIZE)
                .mode("overwrite")
                .save()
            )

            staging_rows = count_table_rows(spark, BRONZE_STAGING_TABLE)
            log.info("CSV rows: %s, rows in %s: %s", csv_rows, BRONZE_STAGING_TABLE, staging_rows)
            if staging_rows == 0:
                raise ValueError(
                    f"{BRONZE_STAGING_TABLE} is empty, {BRONZE_TABLE} was not changed"
                )
            if csv_rows != staging_rows:
                raise ValueError(
                    f"Row counts do not match: {csv_rows} vs {staging_rows}, "
                    f"{BRONZE_TABLE} was not changed"
                )

            # Only a complete, non-empty staging table replaces bronze.
            replace_table(BRONZE_TABLE, BRONZE_STAGING_TABLE)
            log.info("rows in %s: %s", BRONZE_TABLE, count_table_rows(spark, BRONZE_TABLE))
        finally:
            # DROP TABLE IF EXISTS is safe also after the swap (the staging name is gone).
            drop_table(BRONZE_STAGING_TABLE)
    finally:
        spark.stop()