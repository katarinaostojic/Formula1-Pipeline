"""Tests for f1_api.producer and f1_api.consumer. No broker and no API: the functions that
talk to them are replaced. The bronze loader is tested in test_api_bronze.py.

Run: docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config \
         airflow-scheduler python - < tests/api/test_api_kafka.py
"""

import unittest
from unittest import mock

import config
from f1_api import consumer, producer


class ProduceRaceTests(unittest.TestCase):
    PAGES = {
        "laps": [{"p": 1}, {"p": 2}],
        "pitstops": [{"p": 3}],
        "results": [{"p": 4}],
        "driverstandings": [{"p": 5}],
        "constructorstandings": [{"p": 6}],
    }

    @staticmethod
    def fake_fetch(path):
        return ProduceRaceTests.PAGES[path.split("/")[-1]]

    def test_every_page_goes_to_the_topic_of_its_endpoint(self):
        with mock.patch.object(producer, "fetch_all_pages", side_effect=self.fake_fetch) as fetch, \
             mock.patch.object(producer, "produce_messages",
                               side_effect=lambda topic, messages, key=None: len(messages)) as produce:
            sent = producer.produce_race(2099, 1)

        self.assertEqual(sent, {"laps": 2, "pitstops": 1, "results": 1,
                                "driverstandings": 1, "constructorstandings": 1})
        self.assertEqual([c.args[0] for c in fetch.call_args_list],
                         ["2099/1/laps", "2099/1/pitstops", "2099/1/results",
                          "2099/1/driverstandings", "2099/1/constructorstandings"])

        laps_call = produce.call_args_list[0]
        self.assertEqual(laps_call.args[0], config.KAFKA_API_TOPICS["laps"])
        self.assertEqual(laps_call.kwargs["key"], "2099-1")
        self.assertEqual(laps_call.args[1][0],
                         {"season": 2099, "round": 1, "endpoint": "laps", "page": {"p": 1}})
        self.assertEqual(len(laps_call.args[1]), 2)

    def test_failed_fetch_sends_nothing_for_that_endpoint_and_stops(self):
        def fetch(path):
            if path.endswith("pitstops"):
                raise RuntimeError("API down")
            return self.fake_fetch(path)

        with mock.patch.object(producer, "fetch_all_pages", side_effect=fetch) as fetched, \
             mock.patch.object(producer, "produce_messages", return_value=1) as produce:
            with self.assertRaises(RuntimeError):
                producer.produce_race(2099, 1)

        self.assertEqual(produce.call_count, 1)  # only laps were sent
        self.assertEqual(fetched.call_count, 2)  # results were never fetched

    def test_produce_races_creates_the_topics_once(self):
        with mock.patch.object(producer, "create_topic") as create, \
             mock.patch.object(producer, "produce_race", return_value={}) as race:
            producer.produce_races([(2099, 1), (2099, 2)])
        self.assertEqual([c.args[0] for c in create.call_args_list],
                         [*config.KAFKA_API_TOPICS.values(), *config.KAFKA_API_SEASON_TOPICS.values()])
        self.assertEqual(race.call_count, 2)


class ProduceSeasonTests(unittest.TestCase):
    def test_races_are_fetched_per_season_without_a_round(self):
        page = {"MRData": {"limit": "100", "offset": "0", "total": "1"}}
        with mock.patch.object(producer, "fetch_all_pages", return_value=[page]) as fetch, \
             mock.patch.object(producer, "produce_messages",
                               side_effect=lambda topic, messages, key=None: len(messages)) as produce:
            sent = producer.produce_season(2099)

        self.assertEqual(sent, {"races": 1})
        fetch.assert_called_once_with("2099/races")
        topic, messages = produce.call_args.args
        self.assertEqual(topic, config.KAFKA_API_SEASON_TOPICS["races"])
        self.assertEqual(messages, [{"season": 2099, "endpoint": "races", "page": page}])
        self.assertEqual(produce.call_args.kwargs["key"], "2099")

    def test_produce_seasons_creates_the_topics_once(self):
        with mock.patch.object(producer, "create_topic") as create, \
             mock.patch.object(producer, "produce_season", return_value={"races": 1}) as season:
            result = producer.produce_seasons([2098, 2099])
        self.assertEqual([c.args[0] for c in create.call_args_list],
                         [*config.KAFKA_API_TOPICS.values(), *config.KAFKA_API_SEASON_TOPICS.values()])
        self.assertEqual(season.call_count, 2)
        self.assertEqual(result, {2098: {"races": 1}, 2099: {"races": 1}})


def laps_message():
    timings = [{"driverId": "a", "position": "1", "time": "1:30.000"},
               {"driverId": "b", "position": "2", "time": "1:31.500"}]
    page = {"MRData": {"limit": "30", "offset": "0", "total": "2", "RaceTable": {"Races": [
        {"season": "2099", "round": "1", "Laps": [{"number": "1", "Timings": timings}]}]}}}
    return {"season": 2099, "round": 1, "endpoint": "laps", "page": page}


class ConsumeApiRowsTests(unittest.TestCase):
    def test_rows_are_made_from_each_message_and_counted(self):
        messages = {config.KAFKA_API_TOPICS["laps"]: [laps_message()],
                    config.KAFKA_API_TOPICS["pitstops"]: [],
                    config.KAFKA_API_TOPICS["results"]: []}

        def fake_consume(topic, group, handler):
            for message in messages[topic]:
                handler(message)
            return len(messages[topic])

        handled = []
        with mock.patch.object(consumer, "consume_messages", side_effect=fake_consume):
            counts = consumer.consume_api_rows(lambda endpoint, rows: handled.append((endpoint, rows)))

        self.assertEqual(counts, {"laps": 2, "pitstops": 0, "results": 0})
        self.assertEqual(len(handled), 1)
        endpoint, rows = handled[0]
        self.assertEqual(endpoint, "laps")
        self.assertEqual(rows[1]["driverref"], "b")
        self.assertEqual(rows[1]["milliseconds_laptimes"], 91500)

    def test_uses_the_api_consumer_group(self):
        with mock.patch.object(consumer, "consume_messages") as consume:
            consumer.consume_api_rows(lambda endpoint, rows: None)
        self.assertEqual({c.args[1] for c in consume.call_args_list}, {config.KAFKA_API_CONSUMER_GROUP})
        self.assertEqual([c.args[0] for c in consume.call_args_list], [config.KAFKA_API_TOPICS[e] for e in consumer.FLATTEN])

if __name__ == "__main__":
    unittest.main()