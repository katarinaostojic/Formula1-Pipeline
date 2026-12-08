"""Tests for the weather bronze loader (f1_weather/bronze.py). No database and no API: the
functions that talk to them are replaced.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/weather/test_weather_bronze.py
"""

import unittest
from datetime import date
from decimal import Decimal
from unittest import mock

import requests

from config import BRONZE_WEATHER_TABLE
from f1_api.client import ApiError
from f1_weather import bronze


def race(round_=1, lat="52.388800", lng="4.540920", day=date(2099, 3, 1)):
    """One row of find_races_without_weather. Season 2099 so it is never mixed with real data."""
    return (2099, round_, Decimal(lat), Decimal(lng), day)


def answer(first_hour="2099-03-01T00:00"):
    """A small hand-made Open-Meteo answer."""
    return {"hourly": {"time": [first_hour], "precipitation": [0.0]}}


class FindRacesWithoutWeatherTests(unittest.TestCase):
    def setUp(self):
        self.conn = mock.MagicMock()
        self.cursor = self.conn.cursor.return_value.__enter__.return_value
        self.cursor.fetchall.return_value = [race()]

    def test_races_without_a_weather_row_are_selected(self):
        rows = bronze.find_races_without_weather(self.conn)
        sql = self.cursor.execute.call_args.args[0]
        self.assertEqual(rows, [race()])
        self.assertIn("FROM gold.dim_race r", sql)
        self.assertIn("JOIN gold.dim_circuit c ON c.circuit_id = r.circuit_id", sql)
        self.assertIn(f"LEFT JOIN {BRONZE_WEATHER_TABLE} w ON w.season = r.year AND w.round = r.round", sql)
        self.assertIn("WHERE w.season IS NULL", sql)
        self.assertIn("ORDER BY r.year, r.round", sql)

    def test_the_day_is_the_utc_date_of_the_start(self):
        bronze.find_races_without_weather(self.conn)
        sql = self.cursor.execute.call_args.args[0]
        self.assertIn("(r.race_start_utc AT TIME ZONE 'UTC')::date", sql)

    def test_limit_is_used_only_when_given(self):
        for limit in [None, 3]:
            with self.subTest(limit=limit):
                self.cursor.execute.reset_mock()
                bronze.find_races_without_weather(self.conn, limit)
                sql, params = self.cursor.execute.call_args.args
                if limit is None:
                    self.assertNotIn("LIMIT", sql)
                    self.assertEqual(params, [])
                else:
                    self.assertTrue(sql.endswith("LIMIT %s"))
                    self.assertEqual(params, [limit])


class LoadWeatherToBronzeTests(unittest.TestCase):
    def setUp(self):
        self.conn = mock.MagicMock()
        self.cursor = self.conn.cursor.return_value.__enter__.return_value
        patches = [
            mock.patch.object(bronze, "get_connection", return_value=self.conn),
            mock.patch.object(bronze, "find_races_without_weather", return_value=[]),
            mock.patch.object(bronze, "fetch_day_weather", return_value=answer()),
        ]
        self.mocks = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        self.find, self.fetch = self.mocks[1], self.mocks[2]

    def test_every_race_is_fetched_inserted_and_committed(self):
        self.find.return_value = [race(1), race(2, day=date(2099, 3, 8))]

        result = bronze.load_weather_to_bronze()

        self.assertEqual(result, {"stored": 2, "failed": 0})
        # The coordinates (Decimal in the database) go to the API as plain numbers.
        self.assertEqual(
            self.fetch.call_args_list,
            [mock.call(52.3888, 4.54092, date(2099, 3, 1)), mock.call(52.3888, 4.54092, date(2099, 3, 8))],
        )
        self.assertEqual(self.cursor.execute.call_count, 2)
        self.assertEqual(self.conn.commit.call_count, 2)
        sql, values = self.cursor.execute.call_args_list[1].args
        self.assertIn(f"INSERT INTO {BRONZE_WEATHER_TABLE} (season, round, payload)", sql)
        self.assertEqual(values[:2], [2099, 2])
        self.assertEqual(values[2].adapted, answer())

    def test_no_races_means_no_requests(self):
        result = bronze.load_weather_to_bronze()
        self.assertEqual(result, {"stored": 0, "failed": 0})
        self.fetch.assert_not_called()
        self.cursor.execute.assert_not_called()
        self.conn.close.assert_called_once_with()

    def test_limit_goes_to_the_search(self):
        bronze.load_weather_to_bronze(limit=3)
        self.find.assert_called_once_with(self.conn, 3)

    def test_failed_race_is_skipped_and_the_others_are_stored(self):
        errors = {"ApiError": ApiError("down"), "HTTPError": requests.HTTPError("400")}
        for name, error in errors.items():
            with self.subTest(error=name):
                self.cursor.execute.reset_mock()
                self.find.return_value = [race(1), race(2)]
                self.fetch.side_effect = [error, answer()]

                result = bronze.load_weather_to_bronze()

                self.assertEqual(result, {"stored": 1, "failed": 1})
                self.assertEqual(self.cursor.execute.call_count, 1)
                self.assertEqual(self.cursor.execute.call_args.args[1][:2], [2099, 2])

    def test_task_fails_if_no_race_could_be_loaded(self):
        self.find.return_value = [race(1), race(2)]
        self.fetch.side_effect = ApiError("down")
        with self.assertRaises(ApiError):
            bronze.load_weather_to_bronze()
        self.cursor.execute.assert_not_called()
        self.conn.close.assert_called_once_with()

    def test_failed_insert_is_rolled_back_and_raised(self):
        self.find.return_value = [race()]
        self.cursor.execute.side_effect = RuntimeError("database down")
        with self.assertRaises(RuntimeError):
            bronze.load_weather_to_bronze()
        self.conn.rollback.assert_called_once_with()
        self.conn.commit.assert_not_called()
        self.conn.close.assert_called_once_with()

    def test_connection_is_closed_after_success(self):
        self.find.return_value = [race()]
        bronze.load_weather_to_bronze()
        self.conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()