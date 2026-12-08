"""Schema checks.

1. check_schema: compare the columns and types of the data that Spark read (bronze for silver,
   silver for gold) with the schema defined in config.
     - a column that is missing in the input is an error (the load stops),
     - a column with a different type is an error (the load stops),
     - an extra column is only a warning (it is ignored, because every layer selects
       the columns it needs by name).

2. check_write_columns (silver): a check against the table in the database
   (information_schema.columns), before anything is written. A column that we write but the
   table does not have is an error, a column that the table has but we do not write is a
   warning. Only column names are compared.

3. Gold: GOLD_TABLES in config is the schema of every gold table. check_table_definition
   compares it with the real table in Postgres (column names, types and the primary key) and
   check_builder_columns compares it with the columns that the builder makes. Here every
   difference is an error, so that config, builder and table always match.

Bronze has no check of its columns: the CSV is loaded as it is. These checks run in their
own Airflow tasks before the loads (see f1_pipeline/checks.py).

All problems are collected first, so one run shows everything that is wrong.
"""
import logging

from config import (
    SILVER_COLUMNS,
    SILVER_DERIVED_COLUMNS,
    SILVER_READ_TYPE_OVERRIDES,
)
from f1_shared.common import get_connection

log = logging.getLogger(__name__)


def expected_bronze_schema() -> dict:
    """Columns that clean_bronze reads from bronze.csv_f1. Bronze is all text."""
    # Silver columns copied from a bronze column of the same name ...
    names = [name for name, _ in SILVER_COLUMNS if name not in SILVER_DERIVED_COLUMNS]
    # ... plus the bronze columns that derived silver columns are built from.
    for sources in SILVER_DERIVED_COLUMNS.values():
        for source in sources:
            if source not in names:
                names.append(source)
    return {name: "string" for name in names}


def expected_silver_schema() -> dict:
    """Columns and Spark types that Spark sees when it reads silver.csv_f1."""
    return {
        name: SILVER_READ_TYPE_OVERRIDES.get(name, spark_type)
        for name, spark_type in SILVER_COLUMNS
    }


def check_schema(df, expected: dict, source: str) -> None:
    """Compare df.dtypes with the expected {column: Spark type}; raise ValueError on errors."""
    actual = dict(df.dtypes)

    missing = [name for name in expected if name not in actual]
    wrong_type = [
        f"{name} (expected {expected[name]}, got {actual[name]})"
        for name in expected
        if name in actual and actual[name] != expected[name]
    ]
    extra = [name for name in actual if name not in expected]

    if extra:
        log.warning("%s: extra columns are ignored: %s", source, ", ".join(extra))

    problems = []
    if missing:
        problems.append("missing columns: " + ", ".join(missing))
    if wrong_type:
        problems.append("wrong types: " + ", ".join(wrong_type))
    if problems:
        raise ValueError(f"Schema check failed for {source}: " + "; ".join(problems))

    log.info("%s: schema check passed (%s columns)", source, len(expected))


# --- Checks against the table in the database ---


def get_table_columns(table: str) -> list[str]:
    """Column names of a table ('schema.table') from information_schema, in table order."""
    schema, name = table.split(".")
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
                """,
                (schema, name),
            )
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def _table_columns_or_error(table: str) -> list[str]:
    columns = get_table_columns(table)
    if not columns:
        # information_schema returns no rows for a table that does not exist
        raise ValueError(f"{table}: table not found in the database (run the create_schemas DAG)")
    return columns


def check_table_exists(table: str) -> None:
    """Stop with a clear message if the table is not in the database."""
    _table_columns_or_error(table)


def check_write_columns(table: str, our_columns: list[str], source: str) -> None:
    """Silver and gold: every column that we write must exist in the table.

    our_columns: the columns that we are going to write (SILVER_COLUMNS or df.columns).
    source: where our_columns comes from, only used in the messages.
    """
    table_columns = _table_columns_or_error(table)

    missing_in_table = [c for c in our_columns if c not in table_columns]
    extra_in_table = [c for c in table_columns if c not in our_columns]

    if extra_in_table:
        log.warning(
            "%s: the table has columns that %s does not write (they stay empty): %s",
            table, source, ", ".join(extra_in_table),
        )
    if missing_in_table:
        raise ValueError(
            f"Column check failed for {table}: {source} has columns that the table does not "
            f"have: {', '.join(missing_in_table)}. The DDL and the code do not match; if the "
            f"DDL was changed, drop the table and run the create_schemas DAG."
        )

    log.info("%s: column check passed (%s columns)", table, len(our_columns))


# --- Gold: config against the real table, and against the builder ---


def get_table_definition(table: str) -> tuple[dict, list]:
    """Read a table from Postgres: ({column: type as Postgres prints it}, [primary key columns]).

    The types come from format_type, so they look like "integer", "character varying(3)" or
    "numeric(9,6)". A table that does not exist gives an empty dict.
    """
    columns_sql = """
        SELECT a.attname, format_type(a.atttypid, a.atttypmod)
        FROM pg_attribute a
        WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
    """
    key_sql = """
        SELECT a.attname
        FROM pg_index i
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = to_regclass(%s) AND i.indisprimary
        ORDER BY array_position(i.indkey::int2[], a.attnum)
    """
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(columns_sql, (table,))
            columns = {name: type_name for name, type_name in cur.fetchall()}
            cur.execute(key_sql, (table,))
            key = [row[0] for row in cur.fetchall()]
        return columns, key
    finally:
        conn.close()


def check_table_definition(table: str, expected_columns: dict, expected_key: list) -> None:
    """Gold: the table in Postgres must match GOLD_TABLES (names, types and primary key)."""
    columns, key = get_table_definition(table)
    if not columns:
        raise ValueError(f"{table}: table not found in the database (run the create_schemas DAG)")

    missing = [c for c in expected_columns if c not in columns]
    extra = [c for c in columns if c not in expected_columns]
    wrong_type = [
        f"{c} (config {expected_columns[c]}, table {columns[c]})"
        for c in expected_columns
        if c in columns and columns[c] != expected_columns[c]
    ]

    problems = []
    if missing:
        problems.append("columns in config that the table does not have: " + ", ".join(missing))
    if extra:
        problems.append("columns in the table that are not in config: " + ", ".join(extra))
    if wrong_type:
        problems.append("different types: " + ", ".join(wrong_type))
    if set(key) != set(expected_key):
        problems.append(f"primary key (config {expected_key}, table {key})")
    if problems:
        raise ValueError(
            f"Table check failed for {table}: " + "; ".join(problems)
            + ". Config and the table must match; if the DDL was changed, drop the table "
            "and run the create_schemas DAG."
        )

    log.info("%s: table matches GOLD_TABLES (%s columns)", table, len(expected_columns))


def check_builder_columns(table: str, builder_columns: list, expected_columns: dict) -> None:
    """Gold: the builder must make exactly the columns of the table in GOLD_TABLES."""
    missing = [c for c in expected_columns if c not in builder_columns]
    extra = [c for c in builder_columns if c not in expected_columns]

    problems = []
    if missing:
        problems.append("columns that the builder does not make: " + ", ".join(missing))
    if extra:
        problems.append("columns that are not in GOLD_TABLES: " + ", ".join(extra))
    if problems:
        raise ValueError(f"Builder check failed for {table}: " + "; ".join(problems))

    log.info("%s: builder makes the columns of GOLD_TABLES (%s columns)", table, len(builder_columns))