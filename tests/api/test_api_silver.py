"""Tests for the API silver layer (f1_api/silver.py and f1_api/checks.py).

The config and check tests need no database. The builder tests run a real local Spark on
small hand-made API answers (year 2099, so they are never mixed with real data): the first
one takes some seconds because Spark has to start.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/api/test_api_silver.py
"""

import json
import unittest
from decimal import Decimal
from unittest import mock

import config
from f1_api import checks, silver

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

YEAR = 2099
ROUND = 1
RACE_DATE = "2099-03-01"
RACE_TIME = "13:00:00Z"
RACE_START_TEXT = "2099-03-01 13:00"
FIRST_PLACE_MS = 8644411
FASTEST_LAP_TEXT = "1:13.889"
FASTEST_LAP_MS = 73889


class ConfigTests(unittest.TestCase):
    def test_every_endpoint_is_defined_everywhere(self):
        endpoints = set(config.SILVER_API_TABLES)
        self.assertEqual(set(config.SILVER_API_KEYS), endpoints)
        self.assertEqual(set(config.SILVER_API_COLUMNS), endpoints)
        self.assertEqual(set(silver.SILVER_API_BUILDERS), endpoints)

    def test_every_endpoint_has_a_bronze_table(self):
        self.assertLessEqual(set(config.SILVER_API_TABLES), set(config.BRONZE_API_TABLES))

    def test_key_columns_are_silver_columns(self):
        for endpoint, key_columns in config.SILVER_API_KEYS.items():
            with self.subTest(endpoint=endpoint):
                self.assertLessEqual(set(key_columns), set(config.SILVER_API_COLUMNS[endpoint]))

    def test_columns_have_no_duplicates(self):
        for endpoint, columns in config.SILVER_API_COLUMNS.items():
            with self.subTest(endpoint=endpoint):
                self.assertEqual(len(columns), len(set(columns)))

    def test_silver_tables_are_in_the_silver_schema_and_are_not_the_csv_table(self):
        for endpoint, table in config.SILVER_API_TABLES.items():
            with self.subTest(endpoint=endpoint):
                self.assertTrue(table.startswith("silver.api_"))
                self.assertNotEqual(table, config.SILVER_TABLE)


class CheckApiSilverTests(unittest.TestCase):
    def setUp(self):
        patches = [
            mock.patch.object(checks, "check_table_exists"),
            mock.patch.object(checks, "check_write_columns"),
        ]
        self.table_exists, self.write_columns = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)

    def test_passes_when_every_table_is_fine(self):
        checks.check_api_silver()
        table_count = len(config.SILVER_API_TABLES)
        self.assertEqual(self.table_exists.call_count, table_count)
        self.assertEqual(self.write_columns.call_count, table_count)

    def test_checks_the_columns_from_config(self):
        checks.check_api_silver()
        self.write_columns.assert_any_call(
            "silver.api_laps", config.SILVER_API_COLUMNS["laps"], "SILVER_API_COLUMNS"
        )

    def test_all_problems_are_reported_together(self):
        def broken(table, columns, source):
            if table in ("silver.api_laps", "silver.api_races"):
                raise ValueError(f"{table}: broken")

        self.write_columns.side_effect = broken
        with self.assertRaises(ValueError) as error:
            checks.check_api_silver()
        message = str(error.exception)
        self.assertIn("silver.api_laps: broken", message)
        self.assertIn("silver.api_races: broken", message)

    def test_missing_bronze_table_is_an_error(self):
        self.table_exists.side_effect = ValueError("bronze.api_laps: table not found")
        with self.assertRaises(ValueError):
            checks.check_api_silver()


def make_race_page(**race_fields):
    """An API page with one race. The fields of the race are given by the test."""
    race = {"season": str(YEAR), "round": str(ROUND), **race_fields}
    return json.dumps({"MRData": {"RaceTable": {"Races": [race]}}})


def make_standings_page(list_name, rows):
    standings_list = {"season": str(YEAR), "round": str(ROUND), list_name: rows}
    return json.dumps({"MRData": {"StandingsTable": {"StandingsLists": [standings_list]}}})


def make_result(position_text, driver_id, **extra):
    result = {
        "position": "20",
        "positionText": position_text,
        "points": "0",
        "grid": "5",
        "laps": "10",
        "status": "Engine",
        "Driver": {
            "driverId": driver_id,
            "code": "TST",
            "givenName": "Anna",
            "familyName": "Test",
            "dateOfBirth": "2090-05-01",
            "nationality": "Testish",
        },
        "Constructor": {"constructorId": "test_team", "name": "Test Team", "nationality": "Testish"},
        **extra,
    }
    return result


def make_results_page(results, race_time=RACE_TIME):
    return make_race_page(
        raceName="Test Grand Prix",
        date=RACE_DATE,
        time=race_time,
        Circuit={
            "circuitId": "test_ring",
            "circuitName": "Test Ring",
            "Location": {"lat": "52.3888", "long": "4.54092", "locality": "Testville", "country": "Testland"},
        },
        Results=results,
    )


@unittest.skipIf(pyspark is None, "pyspark is not installed")
class SparkTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from f1_shared.common import get_spark_session

        cls.spark = get_spark_session("test_api_silver")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def bronze(self, *payloads):
        """A bronze table with one row per page."""
        rows = [(YEAR, ROUND, payload) for payload in payloads]
        return self.spark.createDataFrame(rows, ["season", "round", "payload"])

    def bronze_season(self, payload):
        """bronze.api_races has no round column."""
        return self.spark.createDataFrame([(YEAR, payload)], ["season", "payload"])


class TimeToMsTests(SparkTestCase):
    def test_times_are_converted_to_milliseconds(self):
        cases = [
            ("1:35.123", 95123),
            ("22.456", 22456),
            ("1:02:03.500", 3723500),
            (None, None),
            ("", None),  # the API sends an empty duration for some pit stops
            ("  ", None),
        ]
        from pyspark.sql import functions as F

        for text, expected in cases:
            with self.subTest(text=text):
                df = self.spark.createDataFrame([(text,)], "t string")
                value = df.select(silver.time_to_ms(F.col("t")).alias("ms")).first()["ms"]
                self.assertEqual(value, expected)


class BuildLapsAndPitstopsTests(SparkTestCase):
    def test_laps_one_row_per_driver_and_lap(self):
        laps = [
            {"number": "1", "Timings": [
                {"driverId": "test_one", "position": "1", "time": "1:30.500"},
                {"driverId": "test_two", "position": "2", "time": "1:31.000"},
            ]},
            {"number": "2", "Timings": [
                {"driverId": "test_one", "position": "1", "time": "1:29.250"},
            ]},
        ]
        rows = silver.build_laps(self.bronze(make_race_page(Laps=laps))).collect()

        self.assertEqual(len(rows), 3)
        by_key = {(r["driverref"], r["lap"]): r for r in rows}
        self.assertEqual(by_key[("test_one", 1)]["milliseconds_laptimes"], 90500)
        self.assertEqual(by_key[("test_two", 1)]["position_laptimes"], 2)
        self.assertEqual(by_key[("test_one", 2)]["milliseconds_laptimes"], 89250)
        self.assertEqual({(r["year"], r["round"]) for r in rows}, {(YEAR, ROUND)})

    def test_pitstops_one_row_per_stop(self):
        stops = [
            {"driverId": "test_one", "stop": "1", "lap": "14", "time": "15:02:11", "duration": "22.456"},
            {"driverId": "test_one", "stop": "2", "lap": "40", "time": "15:50:00", "duration": "1:02.500"},
        ]
        rows = silver.build_pitstops(self.bronze(make_race_page(PitStops=stops))).collect()

        by_stop = {r["stop"]: r for r in rows}
        self.assertEqual(set(by_stop), {1, 2})
        self.assertEqual(by_stop[1]["milliseconds_pitstops"], 22456)
        self.assertEqual(by_stop[2]["milliseconds_pitstops"], 62500)
        self.assertEqual(by_stop[2]["lap_pitstops"], 40)

    def test_pitstop_with_empty_duration_has_no_milliseconds(self):
        stops = [
            {"driverId": "test_one", "stop": "1", "lap": "14", "time": "15:02:11", "duration": ""},
            {"driverId": "test_one", "stop": "2", "lap": "40", "time": "15:50:00", "duration": "22.456"},
        ]
        rows = silver.build_pitstops(self.bronze(make_race_page(PitStops=stops))).collect()

        by_stop = {r["stop"]: r for r in rows}
        self.assertIsNone(by_stop[1]["milliseconds_pitstops"])
        self.assertEqual(by_stop[2]["milliseconds_pitstops"], 22456)


class BuildStandingsTests(SparkTestCase):
    def test_driver_standings(self):
        page = make_standings_page("DriverStandings", [
            {"position": "1", "points": "339", "wins": "11", "Driver": {"driverId": "test_one"}},
            {"position": "2", "points": "12.5", "wins": "0", "Driver": {"driverId": "test_two"}},
        ])
        rows = {r["driverref"]: r for r in silver.build_driver_standings(self.bronze(page)).collect()}

        self.assertEqual(rows["test_one"]["points"], Decimal("339.0"))
        self.assertEqual((rows["test_one"]["position"], rows["test_one"]["wins"]), (1, 11))
        self.assertEqual(rows["test_two"]["points"], Decimal("12.5"))

    def test_driver_without_position_keeps_the_row_with_empty_position(self):
        # At the start of a season the API gives a driver without points only positionText "-".
        page = make_standings_page("DriverStandings", [
            {"position": "1", "points": "25", "wins": "1", "Driver": {"driverId": "test_one"}},
            {"positionText": "-", "points": "0", "wins": "0", "Driver": {"driverId": "test_two"}},
        ])
        rows = {r["driverref"]: r for r in silver.build_driver_standings(self.bronze(page)).collect()}

        self.assertEqual(len(rows), 2)
        self.assertIsNone(rows["test_two"]["position"])
        self.assertEqual(rows["test_two"]["points"], Decimal("0.0"))

    def test_constructor_without_position_keeps_the_row_with_empty_position(self):
        page = make_standings_page("ConstructorStandings", [
            {"positionText": "-", "points": "0", "wins": "0", "Constructor": {"constructorId": "test_team"}},
        ])
        rows = silver.build_constructor_standings(self.bronze(page)).collect()

        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]["position"])

    def test_constructor_standings(self):
        page = make_standings_page("ConstructorStandings", [
            {"position": "1", "points": "540", "wins": "13", "Constructor": {"constructorId": "test_team"}},
        ])
        rows = silver.build_constructor_standings(self.bronze(page)).collect()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["constructorref"], "test_team")
        self.assertEqual(rows[0]["points"], Decimal("540.0"))


class BuildResultsTests(SparkTestCase):
    def finished_result(self):
        return make_result(
            "1", "test_one", position="1", points="25", grid="1", laps="72", status="Finished",
            Time={"millis": str(FIRST_PLACE_MS)},
            FastestLap={
                "rank": "2", "lap": "58", "Time": {"time": FASTEST_LAP_TEXT},
                "AverageSpeed": {"units": "kph", "speed": "207.505"},
            },
        )

    def build(self, results, race_time=RACE_TIME):
        page = make_results_page(results, race_time)
        return silver.build_results(self.bronze(page))

    def test_columns_are_the_columns_of_config(self):
        df = self.build([self.finished_result()])
        self.assertEqual(df.columns, config.SILVER_API_COLUMNS["results"])

    def test_finished_driver(self):
        row = self.build([self.finished_result()]).first()

        self.assertEqual((row["year"], row["round"]), (YEAR, ROUND))
        self.assertEqual(row["driverref"], "test_one")
        self.assertEqual(row["position"], 1)
        self.assertEqual(row["points"], Decimal("25.0"))
        self.assertEqual(row["milliseconds"], FIRST_PLACE_MS)
        self.assertEqual(row["fastestlaptime_ms"], FASTEST_LAP_MS)
        self.assertEqual(row["fastestlapspeed"], Decimal("207.505"))
        self.assertEqual(row["rank"], 2)
        self.assertEqual(row["status"], "Finished")
        self.assertEqual(row["name_x"], "Test Grand Prix")
        self.assertEqual(row["name_y"], "Test Ring")
        self.assertEqual(row["lng"], Decimal("4.540920"))

    def test_race_start_is_one_utc_instant(self):
        from pyspark.sql import functions as F

        df = self.build([self.finished_result()])
        text = df.select(F.date_format("race_start_utc", "yyyy-MM-dd HH:mm").alias("t")).first()["t"]
        self.assertEqual(text, RACE_START_TEXT)

    def test_retired_driver_has_no_position_time_or_fastest_lap(self):
        rows = self.build([self.finished_result(), make_result("R", "test_two")]).collect()
        retired = {r["driverref"]: r for r in rows}["test_two"]

        self.assertIsNone(retired["position"])
        self.assertEqual(retired["positiontext"], "R")
        self.assertIsNone(retired["milliseconds"])
        self.assertIsNone(retired["fastestlap"])
        self.assertIsNone(retired["rank"])
        self.assertIsNone(retired["fastestlaptime_ms"])
        self.assertEqual(retired["status"], "Engine")

    def test_position_order_is_the_place_in_the_list(self):
        results = [make_result("R", "test_two"), make_result("R", "test_three"), make_result("D", "test_four")]
        rows = self.build(results).collect()
        order = {r["driverref"]: r["positionorder"] for r in rows}
        self.assertEqual(order, {"test_two": 1, "test_three": 2, "test_four": 3})

    def test_race_time_that_is_not_utc_is_an_error(self):
        df = self.build([self.finished_result()], race_time="13:00:00+02:00")
        with self.assertRaises(Exception):
            df.collect()

    def test_lapped_driver_gets_the_number_of_laps_behind(self):
        # The leader has 72 laps (finished_result); the API says "Lapped" for both others.
        results = [
            self.finished_result(),
            make_result("12", "test_two", laps="71", status="Lapped"),
            make_result("13", "test_three", laps="70", status="Lapped"),
        ]
        rows = self.build(results).collect()

        status = {r["driverref"]: r["status"] for r in rows}
        self.assertEqual(status["test_two"], "+1 Lap")
        self.assertEqual(status["test_three"], "+2 Laps")

    def test_other_statuses_are_not_changed(self):
        rows = self.build([self.finished_result(), make_result("R", "test_two")]).collect()

        status = {r["driverref"]: r["status"] for r in rows}
        self.assertEqual(status, {"test_one": "Finished", "test_two": "Engine"})

    def test_lapped_driver_with_the_laps_of_the_leader_keeps_the_status(self):
        # Nothing is behind, so there is no number to write: the status stays as the API gave it.
        results = [self.finished_result(), make_result("2", "test_two", laps="72", status="Lapped")]
        rows = self.build(results).collect()

        status = {r["driverref"]: r["status"] for r in rows}
        self.assertEqual(status["test_two"], "Lapped")

    def test_lapped_driver_has_no_milliseconds(self):
        # The API time of a lapped driver is the moment of crossing the line, not the race
        # time, and silver.csv_f1 has no time for lapped drivers: it is dropped.
        results = [
            self.finished_result(),
            make_result("12", "test_two", laps="71", status="Lapped", Time={"millis": "5000000"}),
        ]
        rows = self.build(results).collect()

        by_driver = {r["driverref"]: r for r in rows}
        self.assertEqual(by_driver["test_one"]["milliseconds"], FIRST_PLACE_MS)
        self.assertIsNone(by_driver["test_two"]["milliseconds"])


class BuildRacesTests(SparkTestCase):
    def build(self, races):
        page = json.dumps({"MRData": {"RaceTable": {"Races": races}}})
        return silver.build_races(self.bronze_season(page))

    def test_normal_weekend(self):
        rows = self.build([{
            "season": str(YEAR), "round": "1",
            "FirstPractice": {"date": "2099-02-27", "time": "11:30:00Z"},
            "SecondPractice": {"date": "2099-02-27", "time": "15:00:00Z"},
            "ThirdPractice": {"date": "2099-02-28", "time": "10:30:00Z"},
            "Qualifying": {"date": "2099-02-28", "time": "14:00:00Z"},
        }]).collect()

        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row["year"], row["round"]), (YEAR, 1))
        self.assertEqual(str(row["fp1_date"]), "2099-02-27")
        self.assertEqual(str(row["fp3_date"]), "2099-02-28")
        self.assertEqual(str(row["quali_date"]), "2099-02-28")
        self.assertIsNone(row["sprint_date"])

    def test_sprint_weekend_has_no_second_and_third_practice(self):
        rows = self.build([{
            "season": str(YEAR), "round": "2",
            "FirstPractice": {"date": "2099-03-13", "time": "11:30:00Z"},
            "Qualifying": {"date": "2099-03-13", "time": "15:00:00Z"},
            "SprintShootout": {"date": "2099-03-14", "time": "10:30:00Z"},
            "Sprint": {"date": "2099-03-14", "time": "14:00:00Z"},
        }]).collect()

        row = rows[0]
        self.assertIsNone(row["fp2_date"])
        self.assertIsNone(row["fp3_date"])
        self.assertEqual(str(row["sprint_date"]), "2099-03-14")
        self.assertNotIn("SprintShootout", [c for c in row.asDict()])

    def test_every_race_of_the_season_is_a_row(self):
        races = [{"season": str(YEAR), "round": str(n), "FirstPractice": {"date": "2099-01-01"}} for n in (1, 2, 3)]
        rows = self.build(races).collect()
        self.assertEqual(sorted(r["round"] for r in rows), [1, 2, 3])


class KeepNewRacesTests(SparkTestCase):
    def test_races_that_are_in_the_csv_silver_are_dropped(self):
        df = self.spark.createDataFrame([(YEAR, 1, "a"), (YEAR, 2, "b"), (YEAR, 3, "c")], ["year", "round", "x"])
        known = self.spark.createDataFrame([(YEAR, 1), (YEAR, 2)], ["year", "round"])
        fake_spark = mock.MagicMock()
        # spark.read.format(..).options(..).option(..).load() gives the known races
        fake_spark.read.format.return_value.options.return_value.option.return_value.load.return_value = known

        rows = silver.keep_new_races(fake_spark, df).collect()

        self.assertEqual([(r["year"], r["round"]) for r in rows], [(YEAR, 3)])

    def test_the_csv_silver_is_asked_for_year_and_round(self):
        fake_spark = mock.MagicMock()
        known = self.spark.createDataFrame([(YEAR, 1)], ["year", "round"])
        read_chain = fake_spark.read.format.return_value.options.return_value.option
        read_chain.return_value.load.return_value = known
        df = self.spark.createDataFrame([(YEAR, 1)], ["year", "round"])

        silver.keep_new_races(fake_spark, df)

        read_chain.assert_called_once_with(
            "query", f"SELECT DISTINCT year, round FROM {config.SILVER_TABLE}"
        )


if __name__ == "__main__":
    unittest.main()