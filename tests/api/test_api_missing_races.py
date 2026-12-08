"""Tests for finding the missing races and sending them to Kafka (f1_api/missing_races.py).

Nothing here needs a database, Kafka or the API: they are replaced with mock.patch. Years
are made up (2098, 2099) so that nothing is mixed with real data.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/api/test_api_missing_races.py
"""

import unittest
from datetime import date
from unittest import mock

from f1_api import missing_races, producer

TODAY = date(2099, 6, 15)


def make_connection(first_year, known_rows):
    """A fake connection: the first query gives min(year), the second the known races."""
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (first_year,)
    cursor.fetchall.return_value = known_rows
    conn = mock.MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    return conn, cursor


def make_page(races):
    """An API answer with the given (round, date text) races."""
    return {
        "MRData": {
            "RaceTable": {
                "Races": [{"round": str(round_), "date": text} for round_, text in races]
            }
        }
    }


class MissingRacesTests(unittest.TestCase):
    def test_race_that_is_driven_and_not_known_is_missing(self):
        calendar = {2099: [(1, date(2099, 3, 1)), (2, date(2099, 4, 1))]}

        result = missing_races.missing_races(calendar, known=set(), today=TODAY)

        self.assertEqual(result, [(2099, 1), (2099, 2)])

    def test_known_race_is_not_missing(self):
        calendar = {2099: [(1, date(2099, 3, 1)), (2, date(2099, 4, 1))]}

        result = missing_races.missing_races(calendar, known={(2099, 1)}, today=TODAY)

        self.assertEqual(result, [(2099, 2)])

    def test_race_that_is_not_driven_yet_is_not_missing(self):
        calendar = {2099: [(1, date(2099, 3, 1)), (2, date(2099, 9, 1))]}

        result = missing_races.missing_races(calendar, known=set(), today=TODAY)

        self.assertEqual(result, [(2099, 1)])

    def test_race_of_today_is_not_taken(self):
        calendar = {2099: [(1, TODAY)]}

        self.assertEqual(missing_races.missing_races(calendar, known=set(), today=TODAY), [])

    def test_same_round_of_another_season_is_not_known(self):
        calendar = {2098: [(1, date(2098, 3, 1))], 2099: [(1, date(2099, 3, 1))]}

        result = missing_races.missing_races(calendar, known={(2098, 1)}, today=TODAY)

        self.assertEqual(result, [(2099, 1)])

    def test_result_is_sorted_by_season_and_round(self):
        calendar = {
            2099: [(2, date(2099, 4, 1)), (1, date(2099, 3, 1))],
            2098: [(1, date(2098, 3, 1))],
        }

        result = missing_races.missing_races(calendar, known=set(), today=TODAY)

        self.assertEqual(result, [(2098, 1), (2099, 1), (2099, 2)])


class CalendarTests(unittest.TestCase):
    def test_pages_are_fetched_once_per_season(self):
        pages = {
            "2098/races": [make_page([(1, "2098-03-01")])],
            "2099/races": [make_page([(1, "2099-03-01")]), make_page([(2, "2099-04-01")])],
        }
        with mock.patch.object(missing_races, "fetch_all_pages", side_effect=pages.__getitem__) as fetch:
            season_pages = missing_races.fetch_season_pages([2098, 2099])

        self.assertEqual(season_pages, {2098: pages["2098/races"], 2099: pages["2099/races"]})
        self.assertEqual(fetch.call_count, 2)

    def test_reads_round_and_date_of_every_race_of_every_season(self):
        season_pages = {
            2098: [make_page([(1, "2098-03-01")])],
            2099: [make_page([(1, "2099-03-01")]), make_page([(2, "2099-04-01")])],
        }

        calendar = missing_races.calendar_from_pages(season_pages)

        self.assertEqual(
            calendar,
            {
                2098: [(1, date(2098, 3, 1))],
                2099: [(1, date(2099, 3, 1)), (2, date(2099, 4, 1))],
            },
        )


class LoadKnownRacesTests(unittest.TestCase):
    def test_returns_first_year_and_known_races(self):
        conn, _ = make_connection(2098, [(2098, 1), (2099, 3)])
        with mock.patch.object(missing_races, "get_connection", return_value=conn):
            first_year, known = missing_races.load_known_races()

        self.assertEqual(first_year, 2098)
        self.assertEqual(known, {(2098, 1), (2099, 3)})
        conn.close.assert_called_once()

    def test_both_tables_are_read(self):
        conn, cursor = make_connection(2098, [])
        with mock.patch.object(missing_races, "get_connection", return_value=conn):
            missing_races.load_known_races()

        sql = cursor.execute.call_args_list[-1].args[0]
        self.assertIn(missing_races.SILVER_TABLE, sql)
        self.assertIn(missing_races.RESULTS_TABLE, sql)

    def test_empty_csv_silver_stops_the_task(self):
        conn, _ = make_connection(None, [])
        with mock.patch.object(missing_races, "get_connection", return_value=conn):
            with self.assertRaises(ValueError):
                missing_races.load_known_races()

        conn.close.assert_called_once()


class ProduceMissingRacesTests(unittest.TestCase):
    def run_task(self, season_pages, known, first_year=2098):
        patches = (
            mock.patch.object(missing_races, "date", wraps=date),
            mock.patch.object(missing_races, "load_known_races", return_value=(first_year, known)),
            mock.patch.object(missing_races, "fetch_season_pages", return_value=season_pages),
            mock.patch.object(missing_races, "create_api_topics"),
            mock.patch.object(missing_races, "produce_season"),
            mock.patch.object(missing_races, "produce_races"),
        )
        with patches[0] as fake_date, patches[1], patches[2] as fetch, patches[3] as topics, \
                patches[4] as season, patches[5] as races:
            fake_date.today.return_value = TODAY
            missing_races.produce_missing_races()
        return fetch, topics, season, races

    def test_sends_the_seasons_and_the_missing_races(self):
        pages_2098 = [make_page([(1, "2098-03-01")])]
        pages_2099 = [make_page([(1, "2099-03-01")])]

        fetch, topics, season, races = self.run_task(
            {2098: pages_2098, 2099: pages_2099}, known={(2098, 1)}
        )

        fetch.assert_called_once_with([2098, 2099])
        topics.assert_called_once_with()
        self.assertEqual(
            season.call_args_list, [mock.call(2098, pages_2098), mock.call(2099, pages_2099)]
        )
        races.assert_called_once_with([(2099, 1)])

    def test_the_calendar_pages_that_were_fetched_are_the_ones_that_are_sent(self):
        # The API is asked once per season: the same pages are used to find the missing
        # races and to send the calendar.
        pages = [make_page([(1, "2099-03-01")])]

        _, _, season, _ = self.run_task({2099: pages}, known=set(), first_year=2099)

        self.assertIs(season.call_args.args[1], pages)

    def test_seasons_go_from_the_first_year_of_the_csv_to_the_current_year(self):
        season_pages = {year: [make_page([])] for year in (2097, 2098, 2099)}

        fetch, _, season, _ = self.run_task(season_pages, known=set(), first_year=2097)

        fetch.assert_called_once_with([2097, 2098, 2099])
        self.assertEqual([call.args[0] for call in season.call_args_list], [2097, 2098, 2099])

    def test_nothing_missing_still_sends_the_seasons(self):
        pages = [make_page([(1, "2099-03-01")])]

        _, _, season, races = self.run_task({2099: pages}, known={(2099, 1)}, first_year=2099)

        season.assert_called_once_with(2099, pages)
        races.assert_called_once_with([])


class ProduceSeasonTests(unittest.TestCase):
    def test_given_pages_are_sent_without_asking_the_api(self):
        pages = [make_page([(1, "2099-03-01")])]
        with mock.patch.object(producer, "fetch_all_pages") as fetch, \
                mock.patch.object(producer, "produce_messages", return_value=1) as send:
            sent = producer.produce_season(2099, pages)

        fetch.assert_not_called()
        self.assertEqual(sent, {"races": 1})
        messages = send.call_args.args[1]
        self.assertEqual(messages, [{"season": 2099, "endpoint": "races", "page": pages[0]}])
        self.assertEqual(send.call_args.kwargs["key"], "2099")

    def test_without_pages_the_api_is_asked(self):
        pages = [make_page([(1, "2099-03-01")])]
        with mock.patch.object(producer, "fetch_all_pages", return_value=pages) as fetch, \
                mock.patch.object(producer, "produce_messages", return_value=1):
            producer.produce_season(2099)

        fetch.assert_called_once_with("2099/races")


if __name__ == "__main__":
    unittest.main()