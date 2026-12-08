"""Tests for f1_api.processing. The answers are written inside the tests (no files needed).

Run (from the project root):
    PYTHONPATH=plugins:config python3 -m unittest tests.test_api_processing -v
"""

import unittest
from datetime import date, datetime, timezone
from decimal import Decimal

import config
from f1_api import processing


def page(race_fields):
    """A one-race page like the ones returned by the API."""
    race = {"season": "2099", "round": "1"}
    race.update(race_fields)
    return {"MRData": {"limit": "30", "offset": "0", "total": "1",
                       "RaceTable": {"season": "2099", "round": "1", "Races": [race]}}}


def timing(driver, position, time):
    return {"driverId": driver, "position": position, "time": time}


class ParseTimeTests(unittest.TestCase):
    def test_valid_times(self):
        cases = [
            ("1:35.123", 95123),      # minutes, seconds, milliseconds
            ("22.456", 22456),        # seconds only (22.456 * 1000 is 22455.999... as a float)
            ("1:02.345", 62345),      # a long pit stop
            ("1:02:03.500", 3723500), # hours
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(processing.parse_time_ms(text), expected)

    def test_rounds_half_up(self):
        cases = [("1:35.1234", 95123), ("1:35.1235", 95124)]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(processing.parse_time_ms(text), expected)

    def test_none_and_empty_give_none(self):
        for empty in (None, ""):
            with self.subTest(value=empty):
                self.assertIsNone(processing.parse_time_ms(empty))

    def test_not_a_time_is_refused(self):
        for bad in ("abc", "1:xx.5", "1:2:3:4.5"):
            with self.subTest(text=bad):
                with self.assertRaises(ValueError):
                    processing.parse_time_ms(bad)


class FlattenLapsTests(unittest.TestCase):
    def test_row_values(self):
        pages = [page({"Laps": [{"number": "1", "Timings": [timing("verstappen", "1", "1:35.123")]}]})]
        self.assertEqual(processing.flatten_laps(pages), [{
            "year": 2099, "round": 1, "driverref": "verstappen", "lap": 1,
            "position_laptimes": 1, "milliseconds_laptimes": 95123,
        }])

    def test_lap_cut_between_two_pages_gives_the_same_rows(self):
        lap2 = [timing("a", "1", "1:30.000"), timing("b", "2", "1:31.000"), timing("c", "3", "1:32.000")]
        one_page = [page({"Laps": [{"number": "1", "Timings": [timing("a", "1", "1:35.000")]},
                                   {"number": "2", "Timings": lap2}]})]
        two_pages = [
            page({"Laps": [{"number": "1", "Timings": [timing("a", "1", "1:35.000")]},
                           {"number": "2", "Timings": lap2[:1]}]}),
            page({"Laps": [{"number": "2", "Timings": lap2[1:]}]}),
        ]
        self.assertEqual(processing.flatten_laps(two_pages), processing.flatten_laps(one_page))
        self.assertEqual(len(processing.flatten_laps(two_pages)), 4)

    def test_empty_answer(self):
        empty = {"MRData": {"limit": "30", "offset": "0", "total": "0",
                            "RaceTable": {"Races": []}}}
        self.assertEqual(processing.flatten_laps([empty]), [])


class FlattenPitstopsTests(unittest.TestCase):
    def test_row_values(self):
        pages = [page({"PitStops": [
            {"driverId": "hamilton", "stop": "1", "lap": "2", "time": "15:13:40", "duration": "23.001"},
            {"driverId": "new_driver", "stop": "1", "lap": "2", "time": "15:13:55", "duration": "1:02.345"},
        ]})]
        rows = processing.flatten_pitstops(pages)
        self.assertEqual(rows[0], {
            "year": 2099, "round": 1, "driverref": "hamilton", "stop": 1,
            "lap_pitstops": 2, "milliseconds_pitstops": 23001,
        })
        self.assertEqual(rows[1]["milliseconds_pitstops"], 62345)


def result(driver, position, position_text, status, time=None, fastest=None):
    r = {
        "number": "1", "position": position, "positionText": position_text, "points": "25",
        "Driver": {"driverId": driver, "code": "XXX", "givenName": "Given", "familyName": "Family",
                   "dateOfBirth": "1997-09-30", "nationality": "Dutch"},
        "Constructor": {"constructorId": "team", "name": "Team", "nationality": "Austrian"},
        "grid": "1", "laps": "2", "status": status,
    }
    if time:
        r["Time"] = time
    if fastest:
        r["FastestLap"] = fastest
    return r


RACE = {
    "raceName": "FAKE Grand Prix", "date": "2099-03-01", "time": "15:00:00Z",
    "Circuit": {"circuitId": "fake_ring", "circuitName": "FAKE Ring",
                "Location": {"lat": "10.0000", "long": "20.0000", "locality": "Faketown", "country": "Fakeland"}},
}


class FlattenResultsTests(unittest.TestCase):
    def setUp(self):
        fastest = {"rank": "1", "lap": "2", "Time": {"time": "1:34.987"},
                   "AverageSpeed": {"units": "kph", "speed": "210.123"}}
        race = dict(RACE)
        race["Results"] = [
            result("first", "1", "1", "Finished", {"millis": "190110", "time": "3:10.110"}, fastest),
            result("second", "2", "2", "+1 Lap"),
            result("third", "3", "R", "Engine"),
        ]
        self.rows = processing.flatten_results([page(race)])

    def test_one_row_per_driver(self):
        self.assertEqual([r["driverref"] for r in self.rows], ["first", "second", "third"])

    def test_race_and_circuit_columns(self):
        row = self.rows[0]
        self.assertEqual(row["year"], 2099)
        self.assertEqual(row["name_x"], "FAKE Grand Prix")
        self.assertEqual(row["date"], date(2099, 3, 1))
        self.assertEqual(row["time_races"], "15:00:00")
        self.assertEqual(row["race_start_utc"], datetime(2099, 3, 1, 15, 0, tzinfo=timezone.utc))
        self.assertEqual((row["circuitref"], row["name_y"], row["location"], row["country"]),
                         ("fake_ring", "FAKE Ring", "Faketown", "Fakeland"))
        self.assertEqual((row["lat"], row["lng"], row["alt"]), (Decimal("10.0000"), Decimal("20.0000"), None))

    def test_classified_driver_with_fastest_lap(self):
        row = self.rows[0]
        self.assertEqual((row["position"], row["positiontext"], row["positionorder"]), (1, "1", 1))
        self.assertEqual((row["points"], row["grid"], row["laps"]), (Decimal("25"), 1, 2))
        self.assertEqual(row["milliseconds"], 190110)
        self.assertEqual((row["fastestlap"], row["rank"]), (2, 1))
        self.assertEqual(row["fastestlaptime_ms"], 94987)
        self.assertEqual(row["fastestlapspeed"], Decimal("210.123"))
        self.assertEqual(row["dob"], date(1997, 9, 30))

    def test_lapped_driver_has_no_time_or_fastest_lap(self):
        row = self.rows[1]
        self.assertIsNone(row["milliseconds"])
        self.assertIsNone(row["fastestlap"])
        self.assertIsNone(row["fastestlaptime_ms"])
        self.assertEqual(row["status"], "+1 Lap")

    def test_retired_driver_has_no_position(self):
        row = self.rows[2]
        self.assertEqual(row["positiontext"], "R")
        self.assertIsNone(row["position"])
        self.assertEqual(row["positionorder"], 3)

    def test_race_time_not_in_utc_is_refused(self):
        race = dict(RACE, time="15:00:00+01:00", Results=[result("x", "1", "1", "Finished")])
        with self.assertRaises(ValueError):
            processing.flatten_results([page(race)])

    def test_missing_race_time_gives_none(self):
        race = {k: v for k, v in RACE.items() if k != "time"}
        race["Results"] = [result("x", "1", "1", "Finished")]
        row = processing.flatten_results([page(race)])[0]
        self.assertIsNone(row["time_races"])
        self.assertIsNone(row["race_start_utc"])


class ColumnNamesTests(unittest.TestCase):
    def test_every_column_exists_in_silver(self):
        silver_columns = {name for name, _ in config.SILVER_COLUMNS}
        race = dict(RACE, Results=[result("x", "1", "1", "Finished")])
        pages_by_function = {
            processing.flatten_results: [page(race)],
            processing.flatten_laps: [page({"Laps": [{"number": "1", "Timings": [timing("x", "1", "1:30.000")]}]})],
            processing.flatten_pitstops: [page({"PitStops": [
                {"driverId": "x", "stop": "1", "lap": "1", "time": "15:10:00", "duration": "22.000"}]})],
        }
        for function, pages in pages_by_function.items():
            with self.subTest(function=function.__name__):
                for row in function(pages):
                    self.assertLessEqual(set(row), silver_columns)


if __name__ == "__main__":
    unittest.main()