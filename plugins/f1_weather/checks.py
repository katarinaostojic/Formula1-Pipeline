"""Check that runs in its own Airflow task before the weather silver load.

The load task only writes data. This task stops the DAG before anything is touched: the weather
bronze table exists, and the weather silver table exists and has the columns that the load
writes (SILVER_WEATHER_COLUMNS in config).
"""
import logging

from config import BRONZE_WEATHER_TABLE, SILVER_WEATHER_COLUMNS, SILVER_WEATHER_TABLE
from f1_shared.schema import check_table_exists, check_write_columns

log = logging.getLogger(__name__)


def check_weather_silver() -> None:
    """Before the weather silver load: the bronze table exists, the silver table has our columns."""
    check_table_exists(BRONZE_WEATHER_TABLE)
    check_write_columns(SILVER_WEATHER_TABLE, SILVER_WEATHER_COLUMNS, "SILVER_WEATHER_COLUMNS")
    log.info("Weather silver check passed")