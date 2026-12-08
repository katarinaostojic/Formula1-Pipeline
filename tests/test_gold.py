"""Tests for the gold layer when it reads the API silver tables (f1_pipeline/gold.py).

The builders run on a real local Spark on small hand-made tables (year 2099, so they are never
mixed with real data). The gold tables that the builders read from Postgres are replaced with
small DataFrames through mock.patch on read_table, so no database is needed. The first test
takes some seconds because Spark has to start.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/test_gold.py
"""

import unittest
from datetime import date, datetime
from unittest import mock

import config
from f1_pipeline import gold

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

YEAR = 2099
CSV_ROUND = 1  # a race that silver.csv_f1 has
NEW_ROUND = 2  # a race that only the API has
CSV_RACE_ID = 100
NEW_RACE_ID = CSV_RACE_ID + 1
CSV_DRIVER_ID = 830


class ConfigTests(unittest.TestCase):
    def test_there_is_a_builder_for_every_gold_table(self):
        self.assertEqual(set(gold.GOLD_BUILDERS), set(config.GOLD_TABLES))

    def test_dim_date_end_is_not_in_config_any_more(self):
        self.assertFalse(hasattr(config, "DIM_DATE_END"))


@unittest.skipIf(pyspark is None, "pyspark is not installed")
class GoldTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from f1_shared.common import get_spark_session

        cls.spark = get_spark_session("test_gold")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def df(self, schema, *rows):
        return self.spark.createDataFrame(list(rows), schema)

    def read_tables(self, tables):
        """Replace read_table: the gold dimension 'gold.dim_x' is the DataFrame tables[...]."""
        return mock.patch.object(gold, "read_table", side_effect=lambda spark, table: tables[table])


class AddIdsTests(GoldTestCase):
    def test_new_entities_get_max_plus_one_in_the_order_of_their_ref(self):
        known = self.df("ref string, id int", ("test_a", 1), ("test_b", 5))
        entities = self.df("driverref string", ("test_c",), ("test_a",), ("test_b2",))

        rows = gold.add_ids(entities, "driverref", "driver_id", known).collect()

        ids = {r["driverref"]: r["driver_id"] for r in rows}
        self.assertEqual(ids, {"test_a": 1, "test_b2": 6, "test_c": 7})

    def test_numbering_starts_at_one_when_nothing_is_known(self):
        known = self.df("ref string, id int")
        entities = self.df("driverref string", ("test_b",), ("test_a",))

        rows = gold.add_ids(entities, "driverref", "driver_id", known).collect()

        self.assertEqual({r["driverref"]: r["driver_id"] for r in rows}, {"test_a": 1, "test_b": 2})

    def test_known_ids_come_from_silver_and_from_the_gold_dimension(self):
        silver_df = self.df("driverref string, driverid int", ("test_a", 1), ("test_a", 1))
        gold_dim = self.df("driver_ref string, driver_id int", ("test_a", 1), ("test_b", 2))

        with self.read_tables({"gold.dim_driver": gold_dim}):
            known = gold.known_ids(
                self.spark, silver_df, "driverref", "driverid", "dim_driver", "driver_ref", "driver_id"
            )

        self.assertEqual({(r["ref"], r["id"]) for r in known.collect()}, {("test_a", 1), ("test_b", 2)})


class BuildDimDateTests(GoldTestCase):
    def silver(self, race_date):
        return self.df("date date, dob date", (race_date, date(1997, 9, 30)))

    def api_results(self, *rows):
        return self.df("date date, dob date", *rows)

    def test_csv_only_ends_with_the_last_year_of_the_data(self):
        silver_df = self.silver(date(2023, 8, 27))
        rows = gold.build_dim_date(self.spark, silver_df, {"results": self.api_results()})

        self.assertEqual(rows.count(), 20088)  # 1969-01-01 to 2023-12-31
        self.assertEqual(rows.agg({"full_date": "max"}).first()[0], date(2023, 12, 31))

    def test_a_later_api_race_makes_the_calendar_longer(self):
        silver_df = self.silver(date(2023, 8, 27))
        api = self.api_results((date(2099, 3, 1), date(2002, 2, 11)))

        rows = gold.build_dim_date(self.spark, silver_df, {"results": api})

        self.assertEqual(rows.agg({"full_date": "max"}).first()[0], date(2099, 12, 31))


class BuildDimDriverTests(GoldTestCase):
    SILVER_SCHEMA = (
        "driverid int, driverref string, code string, forename string, surname string, "
        "dob date, nationality string"
    )
    API_SCHEMA = "driverref string, code string, forename string, surname string, dob date, nationality string"
    GOLD_SCHEMA = "driver_ref string, driver_id int"

    def silver(self):
        return self.df(
            self.SILVER_SCHEMA,
            (CSV_DRIVER_ID, "test_csv", "TCS", "Csv", "Driver", date(1997, 9, 30), "Dutch"),
        )

    def api_results(self, *refs):
        rows = [(ref, "TNW", "New", ref, date(2002, 2, 11), "New Zealander") for ref in refs]
        return self.df(self.API_SCHEMA, *rows)

    def build(self, api_df, gold_dim=None):
        gold_dim = gold_dim or self.df(self.GOLD_SCHEMA)
        with self.read_tables({"gold.dim_driver": gold_dim}):
            rows = gold.build_dim_driver(self.spark, self.silver(), {"results": api_df}).collect()
        return {r["driver_ref"]: r for r in rows}

    def test_without_api_data_only_csv_drivers(self):
        drivers = self.build(self.api_results())
        self.assertEqual(set(drivers), {"test_csv"})
        self.assertEqual(drivers["test_csv"]["driver_id"], CSV_DRIVER_ID)

    def test_a_driver_that_csv_has_is_not_added_again(self):
        drivers = self.build(self.api_results("test_csv"))
        self.assertEqual(set(drivers), {"test_csv"})
        self.assertEqual(drivers["test_csv"]["driver_id"], CSV_DRIVER_ID)

    def test_a_new_driver_gets_the_next_id(self):
        drivers = self.build(self.api_results("test_csv", "test_new"))
        self.assertEqual(drivers["test_new"]["driver_id"], CSV_DRIVER_ID + 1)

    def test_a_new_driver_keeps_the_id_when_another_new_driver_arrives(self):
        # test_new got 831 in an earlier run (it is in the gold dimension). test_aaa comes
        # first in the alphabet, but it must not take the ID of test_new.
        gold_dim = self.df(self.GOLD_SCHEMA, ("test_new", CSV_DRIVER_ID + 1))

        drivers = self.build(self.api_results("test_aaa", "test_new"), gold_dim)

        self.assertEqual(drivers["test_new"]["driver_id"], CSV_DRIVER_ID + 1)
        self.assertEqual(drivers["test_aaa"]["driver_id"], CSV_DRIVER_ID + 2)


class BuildDimRaceTests(GoldTestCase):
    SILVER_SCHEMA = (
        "raceid int, circuitid int, circuitref string, date date, year int, round int, "
        "name_x string, race_start_utc timestamp, fp1_date date, fp2_date date, fp3_date date, "
        "quali_date date, sprint_date date"
    )
    RESULTS_SCHEMA = "year int, round int, name_x string, date date, race_start_utc timestamp, circuitref string"
    RACES_SCHEMA = (
        "year int, round int, fp1_date date, fp2_date date, fp3_date date, "
        "quali_date date, sprint_date date"
    )
    CIRCUIT_ID = 7

    def silver(self):
        return self.df(
            self.SILVER_SCHEMA,
            (CSV_RACE_ID, self.CIRCUIT_ID, "test_circuit", date(2099, 2, 22), YEAR, CSV_ROUND,
             "Test GP", datetime(2099, 2, 22, 13, 0), None, None, None, None, None),
        )

    def api_results(self):
        return self.df(
            self.RESULTS_SCHEMA,
            (YEAR, CSV_ROUND, "Test GP", date(2099, 2, 22), datetime(2099, 2, 22, 13, 0), "test_circuit"),
            (YEAR, NEW_ROUND, "Second GP", date(2099, 3, 1), datetime(2099, 3, 1, 13, 0), "test_circuit"),
        )

    def api_races(self):
        return self.df(
            self.RACES_SCHEMA,
            (YEAR, NEW_ROUND, date(2099, 2, 27), None, None, date(2099, 2, 28), None),
        )

    def build(self, gold_races=None):
        tables = {
            "gold.dim_race": gold_races or self.df("race_id int, year int, round int"),
            "gold.dim_circuit": self.df("circuit_ref string, circuit_id int"),
        }
        api = {"results": self.api_results(), "races": self.api_races()}
        with self.read_tables(tables):
            rows = gold.build_dim_race(self.spark, self.silver(), api).collect()
        return {(r["year"], r["round"]): r for r in rows}

    def test_a_race_that_csv_has_is_not_added_again(self):
        races = self.build()
        self.assertEqual(set(races), {(YEAR, CSV_ROUND), (YEAR, NEW_ROUND)})
        self.assertEqual(races[(YEAR, CSV_ROUND)]["race_id"], CSV_RACE_ID)

    def test_a_new_race_gets_the_next_race_id_and_the_circuit_id(self):
        race = self.build()[(YEAR, NEW_ROUND)]
        self.assertEqual(race["race_id"], NEW_RACE_ID)
        self.assertEqual(race["circuit_id"], self.CIRCUIT_ID)
        self.assertEqual(race["race_name"], "Second GP")
        self.assertEqual(race["race_date"], date(2099, 3, 1))

    def test_a_new_race_gets_its_session_dates(self):
        race = self.build()[(YEAR, NEW_ROUND)]
        self.assertEqual(race["fp1_date"], date(2099, 2, 27))
        self.assertEqual(race["quali_date"], date(2099, 2, 28))
        self.assertIsNone(race["fp2_date"])
        self.assertIsNone(race["sprint_date"])

    def test_a_new_race_keeps_the_id_from_an_earlier_run(self):
        gold_races = self.df("race_id int, year int, round int", (500, YEAR, NEW_ROUND))
        self.assertEqual(self.build(gold_races)[(YEAR, NEW_ROUND)]["race_id"], 500)


class BuildFactsTests(GoldTestCase):
    DRIVER_ID = 11
    CONSTRUCTOR_ID = 21
    STATUS_ID = 1

    def gold_tables(self):
        return {
            "gold.dim_race": self.df("race_id int, year int, round int", (NEW_RACE_ID, YEAR, NEW_ROUND)),
            "gold.dim_driver": self.df("driver_ref string, driver_id int", ("test_one", self.DRIVER_ID)),
            "gold.dim_constructor": self.df(
                "constructor_ref string, constructor_id int", ("test_team", self.CONSTRUCTOR_ID)
            ),
            "gold.dim_status": self.df("status string, status_id int", ("Finished", self.STATUS_ID)),
        }

    def test_race_result_of_a_new_race(self):
        silver_df = self.df(
            "raceid int, driverid int, constructorid int, statusid int, year int, round int, "
            "grid int, position int, positiontext string, positionorder int, points double, "
            "laps int, milliseconds int, fastestlap int, rank int, fastestlaptime_ms int, "
            "fastestlapspeed double",
            (CSV_RACE_ID, 1, 2, 1, YEAR, CSV_ROUND, 1, 1, "1", 1, 25.0, 70, 8000000, 30, 1, 73000, 200.0),
        )
        schema = (
            "year int, round int, driverref string, constructorref string, status string, "
            "grid int, position int, positiontext string, positionorder int, points double, "
            "laps int, milliseconds int, fastestlap int, rank int, fastestlaptime_ms int, "
            "fastestlapspeed double"
        )
        api_results = self.df(
            schema,
            # a race that csv has: not taken from the API
            (YEAR, CSV_ROUND, "test_one", "test_team", "Finished", 1, 1, "1", 1, 25.0, 70, 1, 1, 1, 1, 1.0),
            (YEAR, NEW_ROUND, "test_one", "test_team", "Finished", 3, 1, "1", 1, 25.0, 72, 8644411, 40, 1, 73889, 200.5),
        )

        with self.read_tables(self.gold_tables()):
            rows = gold.build_fact_race_result(self.spark, silver_df, {"results": api_results}).collect()

        self.assertEqual(len(rows), 2)
        new = [r for r in rows if r["race_id"] == NEW_RACE_ID][0]
        self.assertEqual(new["driver_id"], self.DRIVER_ID)
        self.assertEqual(new["constructor_id"], self.CONSTRUCTOR_ID)
        self.assertEqual(new["status_id"], self.STATUS_ID)
        self.assertEqual(new["position_text"], "1")
        self.assertEqual(new["milliseconds"], 8644411)
        self.assertEqual(new["fastest_lap_time_ms"], 73889)

    def test_a_driver_that_is_not_in_the_dimension_is_kept_with_a_missing_id(self):
        # The load stops later on NOT NULL; the row must not disappear without a trace.
        silver_df = self.df(
            "raceid int, driverid int, year int, round int, stop int, "
            "lap_pitstops int, milliseconds_pitstops int",
            (CSV_RACE_ID, 1, YEAR, CSV_ROUND, 1, 10, 25000),
        )
        api_stops = self.df(
            "year int, round int, driverref string, stop int, lap_pitstops int, milliseconds_pitstops int",
            (YEAR, NEW_ROUND, "test_unknown", 1, 20, 22000),
        )

        with self.read_tables(self.gold_tables()):
            rows = gold.build_fact_pit_stop(self.spark, silver_df, {"pitstops": api_stops}).collect()

        new = [r for r in rows if r["race_id"] == NEW_RACE_ID]
        self.assertEqual(len(new), 1)
        self.assertIsNone(new[0]["driver_id"])

    def test_laps_of_a_new_race(self):
        silver_df = self.df(
            "raceid int, driverid int, year int, round int, lap int, "
            "position_laptimes int, milliseconds_laptimes int",
            (CSV_RACE_ID, 1, YEAR, CSV_ROUND, 1, 1, 90000),
        )
        api_laps = self.df(
            "year int, round int, driverref string, lap int, position_laptimes int, milliseconds_laptimes int",
            (YEAR, CSV_ROUND, "test_one", 1, 1, 1),  # a race that csv has
            (YEAR, NEW_ROUND, "test_one", 1, 2, 90500),
            (YEAR, NEW_ROUND, "test_one", 2, 1, 89250),
        )

        with self.read_tables(self.gold_tables()):
            rows = gold.build_fact_lap_time(self.spark, silver_df, {"laps": api_laps}).collect()

        self.assertEqual(len(rows), 3)
        by_key = {(r["race_id"], r["lap"]): r for r in rows}
        self.assertEqual(by_key[(NEW_RACE_ID, 1)]["milliseconds"], 90500)
        self.assertEqual(by_key[(NEW_RACE_ID, 2)]["driver_id"], self.DRIVER_ID)

    def test_standings_of_a_new_race(self):
        driver_silver = self.df(
            "raceid int, driverid int, year int, round int, points_driverstandings double, "
            "position_driverstandings int, wins int",
            (CSV_RACE_ID, 1, YEAR, CSV_ROUND, 25.0, 1, 1),
        )
        api_driver = self.df(
            "year int, round int, driverref string, points double, position int, wins int",
            (YEAR, NEW_ROUND, "test_one", 339.0, 1, 11),
        )
        constructor_silver = self.df(
            "raceid int, constructorid int, year int, round int, points_constructorstandings double, "
            "position_constructorstandings int, wins_constructorstandings int",
            (CSV_RACE_ID, 2, YEAR, CSV_ROUND, 40.0, 1, 1),
        )
        api_constructor = self.df(
            "year int, round int, constructorref string, points double, position int, wins int",
            (YEAR, NEW_ROUND, "test_team", 540.0, 1, 13),
        )

        with self.read_tables(self.gold_tables()):
            drivers = gold.build_fact_driver_standings(
                self.spark, driver_silver, {"driverstandings": api_driver}
            ).collect()
            constructors = gold.build_fact_constructor_standings(
                self.spark, constructor_silver, {"constructorstandings": api_constructor}
            ).collect()

        new_driver = [r for r in drivers if r["race_id"] == NEW_RACE_ID][0]
        self.assertEqual((new_driver["driver_id"], new_driver["wins"]), (self.DRIVER_ID, 11))
        new_constructor = [r for r in constructors if r["race_id"] == NEW_RACE_ID][0]
        self.assertEqual(
            (new_constructor["constructor_id"], new_constructor["wins"]), (self.CONSTRUCTOR_ID, 13)
        )

    def test_red_flag_is_counted_per_race_over_csv_and_api_stops(self):
        silver_df = self.df(
            "raceid int, driverid int, year int, round int, stop int, "
            "lap_pitstops int, milliseconds_pitstops int",
            (CSV_RACE_ID, 1, YEAR, CSV_ROUND, 1, 10, 25000),
        )
        long_ms = config.RED_FLAG_PIT_STOP_MS + 1000
        drivers = [f"test_{i}" for i in range(config.RED_FLAG_MIN_DRIVERS)]
        api_rows = [(YEAR, NEW_ROUND, d, 1, 30, long_ms) for d in drivers]
        api_rows.append((YEAR, NEW_ROUND, drivers[0], 2, 40, 22000))  # a normal stop
        api_stops = self.df(
            "year int, round int, driverref string, stop int, lap_pitstops int, milliseconds_pitstops int",
            *api_rows,
        )
        tables = self.gold_tables()
        tables["gold.dim_driver"] = self.df(
            "driver_ref string, driver_id int", *[(d, 100 + i) for i, d in enumerate(drivers)]
        )

        with self.read_tables(tables):
            rows = gold.build_fact_pit_stop(self.spark, silver_df, {"pitstops": api_stops}).collect()

        flags = {(r["race_id"], r["driver_id"], r["stop"]): r["is_red_flag"] for r in rows}
        self.assertEqual(len(flags), 1 + len(api_rows))
        self.assertFalse(flags[(CSV_RACE_ID, 1, 1)])
        for i in range(len(drivers)):
            with self.subTest(driver=i):
                self.assertTrue(flags[(NEW_RACE_ID, 100 + i, 1)])
        self.assertFalse(flags[(NEW_RACE_ID, 100, 2)])

    def test_stop_without_duration_is_not_a_red_flag_and_is_kept(self):
        # The API sends an empty duration for some stops. In a race with a red flag the
        # comparison with the limit is NULL for such a stop, and is_red_flag must be false,
        # not NULL (the column is NOT NULL).
        silver_df = self.df(
            "raceid int, driverid int, year int, round int, stop int, "
            "lap_pitstops int, milliseconds_pitstops int",
            (CSV_RACE_ID, 1, YEAR, CSV_ROUND, 1, 10, 25000),
        )
        long_ms = config.RED_FLAG_PIT_STOP_MS + 1000
        drivers = [f"test_{i}" for i in range(config.RED_FLAG_MIN_DRIVERS)]
        api_rows = [(YEAR, NEW_ROUND, d, 1, 30, long_ms) for d in drivers]
        api_rows.append((YEAR, NEW_ROUND, drivers[0], 2, 40, None))  # no duration
        api_stops = self.df(
            "year int, round int, driverref string, stop int, lap_pitstops int, milliseconds_pitstops int",
            *api_rows,
        )
        tables = self.gold_tables()
        tables["gold.dim_driver"] = self.df(
            "driver_ref string, driver_id int", *[(d, 100 + i) for i, d in enumerate(drivers)]
        )

        with self.read_tables(tables):
            rows = gold.build_fact_pit_stop(self.spark, silver_df, {"pitstops": api_stops}).collect()

        flags = {(r["race_id"], r["driver_id"], r["stop"]): r for r in rows}
        no_duration = flags[(NEW_RACE_ID, 100, 2)]
        self.assertIsNone(no_duration["duration_ms"])
        self.assertIs(no_duration["is_red_flag"], False)

    def test_standings_without_position_are_kept(self):
        # At the start of a season the API gives no position to a driver or a team without points.
        driver_silver = self.df(
            "raceid int, driverid int, year int, round int, points_driverstandings double, "
            "position_driverstandings int, wins int",
            (CSV_RACE_ID, 1, YEAR, CSV_ROUND, 25.0, 1, 1),
        )
        api_driver = self.df(
            "year int, round int, driverref string, points double, position int, wins int",
            (YEAR, NEW_ROUND, "test_one", 0.0, None, 0),
        )
        constructor_silver = self.df(
            "raceid int, constructorid int, year int, round int, points_constructorstandings double, "
            "position_constructorstandings int, wins_constructorstandings int",
            (CSV_RACE_ID, 2, YEAR, CSV_ROUND, 40.0, 1, 1),
        )
        api_constructor = self.df(
            "year int, round int, constructorref string, points double, position int, wins int",
            (YEAR, NEW_ROUND, "test_team", 0.0, None, 0),
        )

        with self.read_tables(self.gold_tables()):
            drivers = gold.build_fact_driver_standings(
                self.spark, driver_silver, {"driverstandings": api_driver}
            ).collect()
            constructors = gold.build_fact_constructor_standings(
                self.spark, constructor_silver, {"constructorstandings": api_constructor}
            ).collect()

        new_driver = [r for r in drivers if r["race_id"] == NEW_RACE_ID]
        self.assertEqual(len(new_driver), 1)
        self.assertIsNone(new_driver[0]["position"])
        new_constructor = [r for r in constructors if r["race_id"] == NEW_RACE_ID]
        self.assertEqual(len(new_constructor), 1)
        self.assertIsNone(new_constructor[0]["position"])


if __name__ == "__main__":
    unittest.main()