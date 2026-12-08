"""Tests for the weather silver layer (f1_weather/silver.py).

The builder tests run a real local Spark on small hand-made Open-Meteo answers (year 2099, so
they are never mixed with real data): the first one takes some seconds because Spark has to start.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/weather/test_weather_silver.py
"""

import json
import unittest
from decimal import Decimal

import config
from f1_weather import silver

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

YEAR = 2099
VARIABLES = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "wind_speed_10m",
    "wind_gusts_10m",
)


def hour(time, **values):
    """One hour of an answer: the time and the values of the variables (missing = null)."""
    return {"time": time, **values}


def make_answer(*hours):
    """An Open-Meteo answer: every variable is one list, the n-th value belongs to the n-th hour."""
    hourly = {"time": [h["time"] for h in hours]}
    for variable in VARIABLES:
        hourly[variable] = [h.get(variable) for h in hours]
    return json.dumps({"latitude": 52.3, "longitude": 4.5, "hourly": hourly})


@unittest.skipIf(pyspark is None, "pyspark is not installed")
class SparkTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from f1_shared.common import get_spark_session

        cls.spark = get_spark_session("test_weather_silver")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def bronze(self, *races):
        """A bronze table with one row per race: races are (round, payload)."""
        rows = [(YEAR, round_, payload) for round_, payload in races]
        return self.spark.createDataFrame(rows, ["season", "round", "payload"])


class ConfigTests(unittest.TestCase):
    def test_the_schema_reads_every_requested_variable(self):
        for variable in config.WEATHER_HOURLY_VARIABLES:
            with self.subTest(variable=variable):
                self.assertIn(variable, silver.WEATHER_SCHEMA)


class BuildWeatherTests(SparkTestCase):
    FULL_HOURS = (
        hour("2099-03-01T13:00", temperature_2m=16.3, relative_humidity_2m=76, precipitation=0.4,
             rain=0.4, wind_speed_10m=24.1, wind_gusts_10m=40.0),
        hour("2099-03-01T14:00", temperature_2m=16.9, relative_humidity_2m=71, precipitation=0.1,
             rain=0.1, wind_speed_10m=27.0, wind_gusts_10m=36.7),
    )

    def build(self, *races):
        return silver.build_weather(self.bronze(*races))

    def rows_by_hour(self, df):
        """The rows by the UTC hour as text, e.g. '13:00' (does not depend on the Python time zone)."""
        from pyspark.sql import functions as F

        rows = df.withColumn("hh", F.date_format("hour_utc", "HH:mm")).collect()
        return {r["hh"]: r for r in rows}

    def test_columns_are_the_columns_of_config(self):
        df = self.build((1, make_answer(*self.FULL_HOURS)))
        self.assertEqual(df.columns, config.SILVER_WEATHER_COLUMNS)

    def test_one_row_per_hour_with_the_values_of_that_hour(self):
        df = self.build((1, make_answer(*self.FULL_HOURS)))
        by_hour = self.rows_by_hour(df)

        self.assertEqual(set(by_hour), {"13:00", "14:00"})
        self.assertEqual({(r["year"], r["round"]) for r in by_hour.values()}, {(YEAR, 1)})
        first, second = by_hour["13:00"], by_hour["14:00"]
        self.assertEqual(first["temperature_c"], Decimal("16.3"))
        self.assertEqual(first["humidity_pct"], 76)
        self.assertEqual(first["precipitation_mm"], Decimal("0.4"))
        self.assertEqual(first["rain_mm"], Decimal("0.4"))
        self.assertEqual(first["wind_speed_kmh"], Decimal("24.1"))
        self.assertEqual(first["wind_gust_kmh"], Decimal("40.0"))
        # the values of the second hour did not get mixed with the first one
        self.assertEqual(second["temperature_c"], Decimal("16.9"))
        self.assertEqual(second["humidity_pct"], 71)
        self.assertEqual(second["wind_gust_kmh"], Decimal("36.7"))

    def test_the_hour_is_a_utc_instant(self):
        from pyspark.sql import functions as F

        df = self.build((1, make_answer(self.FULL_HOURS[0])))
        text = df.select(F.date_format("hour_utc", "yyyy-MM-dd HH:mm").alias("t")).first()["t"]
        self.assertEqual(text, "2099-03-01 13:00")

    def test_a_full_day_gives_24_rows(self):
        hours = [
            hour(f"2099-03-01T{h:02d}:00", temperature_2m=10.0 + h, precipitation=0.0)
            for h in range(24)
        ]
        rows = self.build((1, make_answer(*hours))).collect()
        self.assertEqual(len(rows), 24)
        self.assertEqual(len({r["hour_utc"] for r in rows}), 24)

    def test_every_race_keeps_its_own_round(self):
        rows = self.build(
            (1, make_answer(self.FULL_HOURS[0])),
            (2, make_answer(self.FULL_HOURS[1])),
        ).collect()

        temperature = {r["round"]: r["temperature_c"] for r in rows}
        self.assertEqual(temperature, {1: Decimal("16.3"), 2: Decimal("16.9")})

    def test_a_missing_value_stays_empty_and_the_hour_is_kept(self):
        df = self.build((1, make_answer(
            hour("2099-03-01T13:00", temperature_2m=16.3, precipitation=None),
            hour("2099-03-01T14:00", temperature_2m=16.9, precipitation=0.2),
        )))
        by_hour = self.rows_by_hour(df)

        self.assertEqual(set(by_hour), {"13:00", "14:00"})
        self.assertIsNone(by_hour["13:00"]["precipitation_mm"])
        self.assertEqual(by_hour["13:00"]["temperature_c"], Decimal("16.3"))
        self.assertEqual(by_hour["14:00"]["precipitation_mm"], Decimal("0.2"))


if __name__ == "__main__":
    unittest.main()