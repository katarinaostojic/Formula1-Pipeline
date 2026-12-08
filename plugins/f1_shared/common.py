"""Helpers shared by all DAGs and layers: database connection and running SQL files."""
import logging
import os
from pathlib import Path

import psycopg2
from config import DDL_DIR, JDBC_DRIVER_CLASS, JDBC_PACKAGE, SPARK_IVY_DIR, SPARK_MASTER

log = logging.getLogger(__name__)


def get_connection():
    # All connection settings come from environment variables (see .env_example).
    return psycopg2.connect(  # Returns a connection object (conn) which is later used when sending SQL queries
        host=os.environ["WAREHOUSE_DB_HOST"],
        port=int(os.environ["WAREHOUSE_DB_PORT"]),  # env values are always strings
        dbname=os.environ["WAREHOUSE_DB_NAME"],
        user=os.environ["WAREHOUSE_DB_USER"],
        password=os.environ["WAREHOUSE_DB_PASSWORD"],
    )


def apply_sql_file(conn, path: Path) -> None:
    # Run one .sql file as a single transaction
    sql = path.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()
    log.info("applied: %s", path.name)


def run_ddl_file(file_name: str) -> None:
    # Open a connection, run one file from sql/ddl/, roll back on error, always close.
    path = DDL_DIR / file_name
    if not path.is_file():
        raise FileNotFoundError(f"SQL file not found: {path}")

    conn = get_connection()
    try:
        apply_sql_file(conn, path)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def list_objects() -> None:
    # Log schemas and tables so we can compare with what pgAdmin shows.
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT schema_name FROM information_schema.schemata
                WHERE schema_name IN ('bronze', 'silver', 'gold')
                ORDER BY schema_name
                """
            )
            log.info("schemas: %s", [r[0] for r in cur.fetchall()])

            cur.execute(
                """
                SELECT table_schema, table_name FROM information_schema.tables
                WHERE table_schema IN ('bronze', 'silver', 'gold')
                ORDER BY table_schema, table_name
                """
            )
            for schema, table in cur.fetchall():
                log.info("  %s.%s", schema, table)
    finally:
        conn.close()


# --- Spark / JDBC (shared by all layers) ---


def get_jdbc_options() -> dict:
    # Spark JDBC options for the warehouse; same env variables as get_connection().
    host = os.environ["WAREHOUSE_DB_HOST"]
    port = os.environ["WAREHOUSE_DB_PORT"]
    db_name = os.environ["WAREHOUSE_DB_NAME"]
    return {
        "url": f"jdbc:postgresql://{host}:{port}/{db_name}",
        "user": os.environ["WAREHOUSE_DB_USER"],
        "password": os.environ["WAREHOUSE_DB_PASSWORD"],
        "driver": JDBC_DRIVER_CLASS,
    }


def get_spark_session(app_name: str):
    # Imported here so that parsing a DAG file does not import Spark
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(SPARK_MASTER)
        .config("spark.jars.packages", JDBC_PACKAGE)
        .config("spark.jars.ivy", SPARK_IVY_DIR)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def count_table_rows(spark, table: str) -> int:
    # Count rows through the database, so we compare with what is really stored.
    return (
        spark.read.format("jdbc")
        .options(**get_jdbc_options())
        .option("query", f"SELECT COUNT(*) AS n FROM {table}")
        .load()
        .first()["n"]
    )


# --- SQL statements through psycopg2 ---


def run_sql(sql: str) -> None:
    # Run one SQL string in one transaction: roll back on error, always close.
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def create_staging_table(target: str, staging: str) -> None:
    # Fresh keyless copy of the target table. LIKE copies columns, types and NOT NULL,
    # but not keys. The old table is dropped first, so a leftover from a failed run
    # does not break the next one.
    run_sql(f"DROP TABLE IF EXISTS {staging}; CREATE TABLE {staging} (LIKE {target})")


def drop_table(table: str) -> None:
    run_sql(f"DROP TABLE IF EXISTS {table}")


# --- Upsert (shared by silver and gold) ---


def build_upsert_sql(
    target: str, staging: str, columns: list[str], key_columns: list[str]
) -> str:
    # Staging -> target: insert new rows, update rows whose key already exists.
    column_list = ", ".join(columns)
    key_list = ", ".join(key_columns)
    updates = ",\n    ".join(
        f"{c} = EXCLUDED.{c}" for c in columns if c not in key_columns
    )
    return (
        f"INSERT INTO {target} ({column_list})\n"
        f"SELECT {column_list} FROM {staging}\n"
        f"ON CONFLICT ({key_list}) DO UPDATE SET\n    {updates}"
    )


def run_upsert(
    target: str, staging: str, columns: list[str], key_columns: list[str]
) -> None:
    # One statement in one transaction: either the whole upsert happens or nothing.
    upsert_sql = build_upsert_sql(target, staging, columns, key_columns)
    log.info("upsert SQL:\n%s", upsert_sql)
    run_sql(upsert_sql)

def build_insert_sql(table, key_columns):
    """INSERT of one message into `table`; if the key already exists, the row is replaced.

    The values are passed separately (%s), in the order key columns then payload.
    """
    columns = [*key_columns, "payload"]
    placeholders = ", ".join(["%s"] * len(columns))
    return (
        f"INSERT INTO {table} ({', '.join(columns)})\n"
        f"VALUES ({placeholders})\n"
        f"ON CONFLICT ({', '.join(key_columns)}) DO UPDATE SET\n"
        f"    payload = EXCLUDED.payload,\n"
        f"    ingested_at = now()"
    )
