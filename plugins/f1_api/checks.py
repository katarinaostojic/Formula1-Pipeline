"""Check that runs in its own Airflow task before the API silver load.

The load task only writes data. This task stops the DAG before anything is touched:
every API bronze table exists, and every API silver table exists and has the columns that
the load writes (SILVER_API_COLUMNS in config). All problems are collected first, so one run
shows everything that is wrong.
"""
import logging

from config import BRONZE_API_TABLES, SILVER_API_COLUMNS, SILVER_API_TABLES
from f1_shared.schema import check_table_exists, check_write_columns

log = logging.getLogger(__name__)


def check_api_silver() -> None:
    """Before the API silver load: bronze tables exist, silver tables have our columns."""
    problems = []
    for endpoint, silver_table in SILVER_API_TABLES.items():
        try:
            check_table_exists(BRONZE_API_TABLES[endpoint])
            check_write_columns(silver_table, SILVER_API_COLUMNS[endpoint], "SILVER_API_COLUMNS")
        except ValueError as e:
            problems.append(str(e))

    if problems:
        raise ValueError("API silver check failed:\n" + "\n".join(problems))

    log.info("API silver check passed (%s tables)", len(SILVER_API_TABLES))