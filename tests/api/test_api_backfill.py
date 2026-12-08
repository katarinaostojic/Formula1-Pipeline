"""Tests for the back-fill of silver.csv_f1 from the API (f1_api/backfill.py).

The back-fill is two SQL UPDATEs (session dates, fastest lap), so nothing here needs a database or
Spark: the SQL text and the flow around them (transaction, empty bronze, rollback) are tested
with mock.patch.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/api/test_api_backfill.py
"""

import unittest
from unittest import mock

import config
from f1_api import backfill


def make_connection(bronze_rows=10, rowcount=7):
    """A fake connection whose cursor answers count(*) with bronze_rows and UPDATE with rowcount."""
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (bronze_rows,)
    cursor.rowcount = rowcount
    conn = mock.MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    return conn, cursor


class ConfigTests(unittest.TestCase):
    def test_columns_are_columns_of_silver_csv(self):
        silver_columns = {name for name, _ in config.SILVER_COLUMNS}
        self.assertLessEqual(set(backfill.BACKFILL_COLUMNS), silver_columns)

    def test_every_session_date_has_an_api_session(self):
        self.assertEqual(
            set(backfill.SESSION_DATE_SOURCES),
            {"fp1_date", "fp2_date", "fp3_date", "quali_date", "sprint_date"},
        )


class SessionDatesSqlTests(unittest.TestCase):
    def setUp(self):
        self.sql = backfill.build_session_dates_sql()

    def test_updates_the_csv_table_from_bronze_races(self):
        self.assertTrue(self.sql.startswith(f"UPDATE {config.SILVER_TABLE} AS c"))
        self.assertIn(f"FROM {backfill.RACES_TABLE} AS b", self.sql)
        self.assertIn("c.year = s.year AND c.round = s.round", self.sql)

    def test_every_date_is_read_from_its_api_session(self):
        for column, session in backfill.SESSION_DATE_SOURCES.items():
            with self.subTest(column=column):
                self.assertIn(f"(r -> '{session}' ->> 'date')::date AS {column}", self.sql)

    def test_existing_date_is_kept_and_row_with_nothing_to_fill_is_not_touched(self):
        for column in backfill.SESSION_DATE_SOURCES:
            with self.subTest(column=column):
                self.assertIn(f"{column} = COALESCE(c.{column}, s.{column})", self.sql)
                self.assertIn(f"(c.{column} IS NULL AND s.{column} IS NOT NULL)", self.sql)

    def test_no_staging_table_is_used(self):
        self.assertNotIn("staging", self.sql.lower())


class FastestLapSqlTests(unittest.TestCase):
    def setUp(self):
        self.sql = backfill.build_fastest_lap_sql()

    def test_updates_the_csv_table_from_bronze_results(self):
        self.assertTrue(self.sql.startswith(f"UPDATE {config.SILVER_TABLE} AS c"))
        self.assertIn(f"FROM {backfill.RESULTS_TABLE} AS b", self.sql)

    def test_row_is_matched_by_race_and_driver(self):
        self.assertIn(
            "c.year = s.year AND c.round = s.round AND c.driverref = s.driverref", self.sql
        )
        self.assertIn("res -> 'Driver' ->> 'driverId' AS driverref", self.sql)

    def test_every_fastest_lap_column_is_filled_only_when_empty(self):
        for column in backfill.FASTEST_LAP_COLUMNS:
            with self.subTest(column=column):
                self.assertIn(f"{column} = COALESCE(c.{column}, s.{column})", self.sql)
                self.assertIn(f"(c.{column} IS NULL AND s.{column} IS NOT NULL)", self.sql)

    def test_values_are_read_from_the_fastest_lap_of_the_api(self):
        self.assertIn("(res -> 'FastestLap' ->> 'lap')::int AS fastestlap", self.sql)
        self.assertIn("(res -> 'FastestLap' ->> 'rank')::int AS rank", self.sql)
        self.assertIn("'AverageSpeed' ->> 'speed')::numeric AS fastestlapspeed", self.sql)
        self.assertIn("AS fastestlaptime_ms", self.sql)

    def test_lap_time_is_turned_into_milliseconds(self):
        self.assertIn("* 60000", self.sql)
        self.assertIn("* 1000", self.sql)

    def test_no_staging_table_is_used(self):
        self.assertNotIn("staging", self.sql.lower())


class UpdateCsvSilverTests(unittest.TestCase):
    def test_runs_both_updates_and_returns_the_number_of_rows(self):
        conn, cursor = make_connection()
        cursor.rowcount = 7
        with mock.patch.object(backfill, "get_connection", return_value=conn):
            updated = backfill.update_csv_silver()

        self.assertEqual(updated, {"session_dates": 7, "fastest_lap": 7})
        executed = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertEqual(
            executed[1:], [backfill.build_session_dates_sql(), backfill.build_fastest_lap_sql()]
        )
        conn.commit.assert_called_once()
        conn.close.assert_called_once()

    def test_empty_bronze_stops_before_the_updates(self):
        conn, cursor = make_connection(bronze_rows=0)
        with mock.patch.object(backfill, "get_connection", return_value=conn):
            with self.assertRaises(ValueError):
                backfill.update_csv_silver()

        self.assertEqual(cursor.execute.call_count, 1)
        conn.commit.assert_not_called()
        conn.close.assert_called_once()

    def test_error_in_the_second_update_rolls_back_both(self):
        conn, cursor = make_connection()
        cursor.execute.side_effect = [None, None, RuntimeError("boom")]
        with mock.patch.object(backfill, "get_connection", return_value=conn):
            with self.assertRaises(RuntimeError):
                backfill.update_csv_silver()

        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()
        conn.close.assert_called_once()


class BackfillFlowTests(unittest.TestCase):
    def test_checks_run_before_the_update(self):
        calls = []
        counts = {"session_dates": 3, "fastest_lap": 2}
        with mock.patch.object(backfill, "check_table_exists", side_effect=lambda t: calls.append(t)), \
             mock.patch.object(backfill, "check_write_columns", side_effect=lambda *a: calls.append("columns")), \
             mock.patch.object(backfill, "update_csv_silver", side_effect=lambda: calls.append("update") or counts):
            backfill.backfill_csv_silver()

        self.assertEqual(
            calls, [backfill.RACES_TABLE, backfill.RESULTS_TABLE, "columns", "update"]
        )

    def test_missing_bronze_table_stops_the_task(self):
        with mock.patch.object(backfill, "check_table_exists", side_effect=RuntimeError("missing")), \
             mock.patch.object(backfill, "update_csv_silver") as update:
            with self.assertRaises(RuntimeError):
                backfill.backfill_csv_silver()

        update.assert_not_called()


if __name__ == "__main__":
    unittest.main()