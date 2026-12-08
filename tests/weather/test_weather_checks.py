"""Tests for the weather silver check (f1_weather/checks.py) and for the weather part of the
config. No database: the functions that look at the tables are replaced.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/weather/test_weather_checks.py
"""

import unittest
from unittest import mock

import config
from f1_weather import checks


class CheckWeatherSilverTests(unittest.TestCase):
    def setUp(self):
        patches = [
            mock.patch.object(checks, "check_table_exists"),
            mock.patch.object(checks, "check_write_columns"),
        ]
        self.mocks = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        self.table_exists, self.write_columns = self.mocks

    def test_bronze_table_and_silver_columns_are_checked(self):
        checks.check_weather_silver()
        self.table_exists.assert_called_once_with(config.BRONZE_WEATHER_TABLE)
        self.write_columns.assert_called_once_with(
            config.SILVER_WEATHER_TABLE, config.SILVER_WEATHER_COLUMNS, "SILVER_WEATHER_COLUMNS"
        )

    def test_missing_bronze_table_stops_the_check(self):
        self.table_exists.side_effect = ValueError("bronze.api_weather does not exist")
        with self.assertRaises(ValueError):
            checks.check_weather_silver()
        self.write_columns.assert_not_called()

    def test_wrong_silver_columns_stop_the_check(self):
        self.write_columns.side_effect = ValueError("silver.weather has no column hour_utc")
        with self.assertRaises(ValueError):
            checks.check_weather_silver()


class WeatherConfigTests(unittest.TestCase):
    def test_weather_tables_are_not_in_the_api_dictionaries(self):
        # The API loops (Kafka consumer, API silver check) go through these dictionaries and
        # expect a topic and an API schema for every entry.
        self.assertNotIn(config.BRONZE_WEATHER_TABLE, config.BRONZE_API_TABLES.values())
        self.assertNotIn(config.SILVER_WEATHER_TABLE, config.SILVER_API_TABLES.values())

    def test_silver_keys_are_silver_columns(self):
        self.assertTrue(set(config.SILVER_WEATHER_KEYS) <= set(config.SILVER_WEATHER_COLUMNS))

    def test_gold_weather_table_is_defined_by_race(self):
        table = config.GOLD_TABLES["fact_race_weather"]
        self.assertEqual(table["primary_key"], ["race_id"])
        self.assertIn("is_rain", table["columns"])
        self.assertEqual(config.GOLD_KEYS["fact_race_weather"], ["race_id"])

    def test_every_requested_hourly_variable_is_a_silver_input(self):
        # The schema of silver/weather.py reads these lists from the answer.
        expected = {
            "temperature_2m", "relative_humidity_2m", "precipitation",
            "rain", "wind_speed_10m", "wind_gusts_10m",
        }
        self.assertEqual(set(config.WEATHER_HOURLY_VARIABLES), expected)

    def test_rain_threshold_is_positive(self):
        self.assertGreater(config.RAIN_MIN_PRECIPITATION_MM, 0)


if __name__ == "__main__":
    unittest.main()