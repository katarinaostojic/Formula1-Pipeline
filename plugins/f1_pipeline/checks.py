"""Checks that run in their own Airflow tasks before each load.

The load tasks only write data. These tasks stop the DAG before anything is touched:
  - check_csv:    the source CSV exists, is not empty and has at least one data row,
  - check_silver: the bronze table has the columns that silver reads, and the silver table
                  has the columns that silver writes,
  - check_gold:   the silver table has the expected columns and types, the API silver tables
                  exist with the columns that gold reads (they may be empty, the API is
                  optional), and every gold table in Postgres matches GOLD_TABLES in config.

A check task has no outlets, so it never reports an Asset as updated. If it fails, the load
task after it does not run, and neither do the DAGs that are scheduled on its Asset.
"""
import csv
import logging

from config import (
    BRONZE_TABLE,
    CSV_FILE_NAME,
    DATA_DIR,
    GOLD_SCHEMA,
    GOLD_TABLES,
    SILVER_API_COLUMNS,
    SILVER_API_TABLES,
    SILVER_COLUMNS,
    SILVER_TABLE,
)
from f1_shared.common import get_jdbc_options, get_spark_session
from f1_shared.schema import (
    check_schema,
    check_table_definition,
    check_table_exists,
    check_write_columns,
    expected_bronze_schema,
    expected_silver_schema,
)

log = logging.getLogger(__name__)


def check_csv(file_name: str = CSV_FILE_NAME) -> None:
    """The CSV exists, is not empty, and has a header and at least one data row.

    Plain Python, no Spark: only the first two rows are read, so it is instant. The exact
    row count is compared later, in the bronze load (CSV against the staging table).
    """
    path = DATA_DIR / file_name
    if not path.is_file():
        raise FileNotFoundError(f"CSV file not found: {path}")
    if path.stat().st_size == 0:
        raise ValueError(f"CSV file is empty (0 bytes): {path}")

    # errors="replace": only the structure is checked here, not the encoding of the values
    with path.open(newline="", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        first_row = next(reader, None)

    # The first column of this file has no name, so only the other header cells are checked.
    if not header or not any(cell.strip() for cell in header[1:]):
        raise ValueError(f"CSV file has no header: {path}")
    if first_row is None or not any(cell.strip() for cell in first_row):
        raise ValueError(f"CSV file has a header but no data rows: {path}")

    log.info("%s: CSV check passed (%s columns in the header)", file_name, len(header))


def _read_table_schema_only(spark, table: str):
    # Spark reads only the schema here (it runs a query that returns no rows), not the data.
    return (
        spark.read.format("jdbc")
        .options(**get_jdbc_options())
        .option("dbtable", table)
        .load()
    )


def check_silver() -> None:
    """Before the silver load: bronze has what cleaning reads, silver has what we write."""
    check_table_exists(BRONZE_TABLE)
    spark = get_spark_session("check_silver")
    try:
        bronze_df = _read_table_schema_only(spark, BRONZE_TABLE)
        # Stop early if bronze lost a column that cleaning needs (extra columns only warn).
        check_schema(bronze_df, expected_bronze_schema(), BRONZE_TABLE)
    finally:
        spark.stop()

    # Config and the silver table must have the same columns, otherwise the upsert would
    # fail at the end of the load.
    check_write_columns(SILVER_TABLE, [name for name, _ in SILVER_COLUMNS], "SILVER_COLUMNS")


def check_gold() -> None:
    """Before the gold load: silver has what the builders read, gold tables match config."""
    # Every gold table is checked, and all problems are reported together.
    problems = []
    for table, spec in GOLD_TABLES.items():
        try:
            check_table_definition(f"{GOLD_SCHEMA}.{table}", spec["columns"], spec["primary_key"])
        except ValueError as e:
            problems.append(str(e))
    if problems:
        raise ValueError("Gold tables do not match GOLD_TABLES:\n" + "\n".join(problems))

    # The API silver tables are created by 02_silver.sql, so they exist even when the API
    # never ran. Gold only needs them to exist with the right columns; empty is fine.
    api_problems = []
    for endpoint, table in SILVER_API_TABLES.items():
        try:
            check_write_columns(table, SILVER_API_COLUMNS[endpoint], "SILVER_API_COLUMNS")
        except ValueError as e:
            api_problems.append(str(e))
    if api_problems:
        raise ValueError("API silver tables do not match config:\n" + "\n".join(api_problems))

    check_table_exists(SILVER_TABLE)
    spark = get_spark_session("check_gold")
    try:
        silver_df = _read_table_schema_only(spark, SILVER_TABLE)
        # Silver is typed, so here both the names and the types are checked.
        check_schema(silver_df, expected_silver_schema(), SILVER_TABLE)
    finally:
        spark.stop()