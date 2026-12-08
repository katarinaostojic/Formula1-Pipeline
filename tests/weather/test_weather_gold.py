"""Tests for the weather fact table of the gold layer (f1_pipeline/gold.py, build_fact_race_weather).

The builder runs on a real local Spark on small hand-made tables (year 2099, so they are never
mixed with real data). The tables that the builder reads from Postgres (silver.weather,
gold.dim_race, gold.fact_race_result) are replaced with small DataFrames through mock.patch on
read_table, so no database is needed. The first test takes some seconds because Spark has to start.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/weather/test_weather_gold.py
"""

import unittest
from datetime import datetime
from decimal import Decimal
from unittest import mock

import config
from f1_pipeline import gold

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

YEAR = 2099
RACE_ID = 100
OTHER_RACE_ID = 101
MS_PER_HOUR = 60 * 60 * 1000
# Zandvoort 2023: the race lasted 2 h 24 min 4 s (red flag included).
LONG_RACE_MS = 8644411

WEATHER_SCHEMA = (
    "year int, round int, hour_utc timestamp, temperature_c double, humidity_pct int, "
    "precipitation_mm double, rain_mm double, wind_speed_kmh double, wind_gust_kmh double"
)
RACES_SCHEMA = "race_id int, year int, round int, race_start_utc timestamp"
RESULTS_SCHEMA = "race_id int, position int, milliseconds int"


def weather_day(round_, precipitation=None):
    """The hours 12:00 to 17:00 of 2099-03-01 for a race. Temperature rises 1 degree per hour."""
    precipitation = precipitation or {}
    return [
        (
            YEAR, round_, datetime(2099, 3, 1, h, 0), 10.0 + (h - 12), 90 - 10 * (h - 12),
            precipitation.get(h, 0.0), precipitation.get(h, 0.0), 20.0 + (h - 12), 30.0 + (h - 12),
        )
        for h in range(12, 18)
    ]


class ConfigTests(unittest.TestCase):
    def test_the_weather_fact_has_a_builder_but_is_not_loaded_with_the_other_facts(self):
        # It needs silver.weather, which the weather flow loads after the gold facts.
        self.assertIn("fact_race_weather", gold.GOLD_BUILDERS)
        self.assertNotIn("fact_race_weather", gold.GOLD_FACT_BUILDERS)
        self.assertNotIn("fact_race_weather", gold.GOLD_DIMENSION_BUILDERS)


@unittest.skipIf(pyspark is None, "pyspark is not installed")
class GoldTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from f1_shared.common import get_spark_session

        cls.spark = get_spark_session("test_weather_gold")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def df(self, schema, *rows):
        return self.spark.createDataFrame(list(rows), schema)

    def read_tables(self, tables):
        """Replace read_table: the table 'gold.dim_x' is the DataFrame tables[...]."""
        return mock.patch.object(gold, "read_table", side_effect=lambda spark, table: tables[table])


class BuildFactRaceWeatherTests(GoldTestCase):
    def build(self, weather_rows, races=None, winners=None):
        races = races or [(RACE_ID, YEAR, 1, datetime(2099, 3, 1, 13, 0))]
        winners = winners or [(RACE_ID, 1, LONG_RACE_MS)]
        tables = {
            config.SILVER_WEATHER_TABLE: self.df(WEATHER_SCHEMA, *weather_rows),
            "gold.dim_race": self.df(RACES_SCHEMA, *races),
            "gold.fact_race_result": self.df(RESULTS_SCHEMA, *winners),
        }
        with self.read_tables(tables):
            df = gold.build_fact_race_weather(self.spark, None, {})
            rows = df.collect()
        return df, {r["race_id"]: r for r in rows}

    def test_columns_are_the_columns_of_config(self):
        df, _ = self.build(weather_day(1))
        self.assertEqual(df.columns, list(config.GOLD_TABLES["fact_race_weather"]["columns"]))

    def test_the_hours_that_overlap_the_race_are_used(self):
        # Start 13:00, 2 h 24 min: the race ends at 15:24, so the hours that end at 14:00, 15:00
        # and 16:00 (16:00 is the hour 15:00-16:00, which the race overlaps) are used. The hour
        # that ends at 13:00 (before the start) and the one that ends at 17:00 are not.
        _, races = self.build(weather_day(1, {14: 0.3, 15: 0.1}))
        race = races[RACE_ID]

        self.assertEqual(race["hours"], 3)
        self.assertEqual(race["avg_temperature_c"], Decimal("13.0"))   # 12, 13, 14 -> 13
        self.assertEqual(race["avg_humidity_pct"], Decimal("60.0"))    # 70, 60, 50 -> 60
        self.assertEqual(race["total_precipitation_mm"], Decimal("0.4"))
        self.assertEqual(race["avg_wind_speed_kmh"], Decimal("23.0"))  # 22, 23, 24 -> 23
        self.assertEqual(race["max_wind_gust_kmh"], Decimal("34.0"))
        self.assertTrue(race["is_rain"])

    def test_an_hour_that_ends_when_the_race_ends_is_the_last_one(self):
        # Exactly 2 hours: the race ends at 15:00. The hour that ends at 15:00 is used, the next
        # hour (15:00-16:00) starts when the race is over, so it is not.
        _, races = self.build(weather_day(1), winners=[(RACE_ID, 1, 2 * MS_PER_HOUR)])
        race = races[RACE_ID]

        self.assertEqual(race["hours"], 2)
        self.assertEqual(race["avg_temperature_c"], Decimal("12.5"))  # 12, 13

    def test_no_rain_when_nothing_fell_during_the_race(self):
        # It rained before the race (hour 12) and after it (hour 17), not during it.
        _, races = self.build(weather_day(1, {12: 2.0, 17: 5.0}))
        race = races[RACE_ID]

        self.assertEqual(race["total_precipitation_mm"], Decimal("0.0"))
        self.assertFalse(race["is_rain"])

    def test_rain_starts_at_the_limit_from_config(self):
        limit = gold.RAIN_MIN_PRECIPITATION_MM
        for precipitation, expected in [(0.0, False), (float(limit), True)]:
            with self.subTest(precipitation=precipitation):
                _, races = self.build(weather_day(1, {14: precipitation}))
                self.assertIs(races[RACE_ID]["is_rain"], expected)

    def test_only_the_time_of_the_winner_is_used(self):
        # The second driver finished later, but the race time is the one of the winner.
        winners = [(RACE_ID, 1, 2 * MS_PER_HOUR), (RACE_ID, 2, 5 * MS_PER_HOUR)]
        _, races = self.build(weather_day(1), winners=winners)
        self.assertEqual(races[RACE_ID]["hours"], 2)

    def test_a_race_without_the_time_of_the_winner_has_no_row(self):
        _, races = self.build(weather_day(1), winners=[(RACE_ID, 1, None)])
        self.assertEqual(races, {})

    def test_a_race_without_weather_has_no_row(self):
        # Weather exists for round 1 only; race 101 is round 2.
        races = [
            (RACE_ID, YEAR, 1, datetime(2099, 3, 1, 13, 0)),
            (OTHER_RACE_ID, YEAR, 2, datetime(2099, 3, 1, 13, 0)),
        ]
        winners = [(RACE_ID, 1, LONG_RACE_MS), (OTHER_RACE_ID, 1, LONG_RACE_MS)]
        _, result = self.build(weather_day(1), races=races, winners=winners)
        self.assertEqual(set(result), {RACE_ID})

    def test_every_race_gets_its_own_row(self):
        races = [
            (RACE_ID, YEAR, 1, datetime(2099, 3, 1, 13, 0)),
            (OTHER_RACE_ID, YEAR, 2, datetime(2099, 3, 1, 13, 0)),
        ]
        winners = [(RACE_ID, 1, LONG_RACE_MS), (OTHER_RACE_ID, 1, LONG_RACE_MS)]
        weather = weather_day(1, {14: 0.5}) + weather_day(2)
        _, result = self.build(weather, races=races, winners=winners)

        self.assertEqual(set(result), {RACE_ID, OTHER_RACE_ID})
        self.assertTrue(result[RACE_ID]["is_rain"])
        self.assertFalse(result[OTHER_RACE_ID]["is_rain"])


if __name__ == "__main__":
    unittest.main()