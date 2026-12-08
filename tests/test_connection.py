"""Smoke test: connect to the warehouse Postgres and print basic info."""
import os

import psycopg2

conn = psycopg2.connect(
    host=os.environ["WAREHOUSE_DB_HOST"],
    port=int(os.environ["WAREHOUSE_DB_PORT"]),
    dbname=os.environ["WAREHOUSE_DB_NAME"],
    user=os.environ["WAREHOUSE_DB_USER"],
    password=os.environ["WAREHOUSE_DB_PASSWORD"],
)

with conn, conn.cursor() as cur:
    cur.execute("SELECT current_database(), version();")
    print(cur.fetchone())

conn.close()