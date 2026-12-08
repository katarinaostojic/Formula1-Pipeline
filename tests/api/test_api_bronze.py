"""Tests for the API bronze loader (f1_api/bronze.py). No broker and no database: the functions
that talk to them are replaced.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/api/test_api_bronze.py
"""

import unittest
from unittest import mock

import config
from f1_api import bronze
from f1_shared.common import build_insert_sql


def page(offset="0", total="2", **extra):
    """A small hand-made API answer. Season 2099 so it is never mixed with real data."""
    return {"MRData": {"limit": "100", "offset": offset, "total": total, **extra}}


def race_message(endpoint="laps", round_=1, offset="0"):
    return {"season": 2099, "round": round_, "endpoint": endpoint, "page": page(offset)}


def season_message(offset="0"):
    return {"season": 2099, "endpoint": "races", "page": page(offset)}


class GetPageOffsetTests(unittest.TestCase):
    def test_offset_is_converted_to_int(self):
        for text, expected in [("0", 0), ("100", 100), ("1000", 1000)]:
            with self.subTest(offset=text):
                self.assertEqual(bronze.get_page_offset(page(text)), expected)

    def test_missing_or_invalid_offset_is_an_error(self):
        broken_pages = {
            "no MRData": {},
            "no offset": {"MRData": {}},
            "not a number": {"MRData": {"offset": "abc"}},
            "no dict": None,
        }
        for name, broken in broken_pages.items():
            with self.subTest(case=name):
                with self.assertRaises(ValueError):
                    bronze.get_page_offset(broken)


class BuildInsertSqlTests(unittest.TestCase):
    def test_per_race_table_has_round_in_the_key(self):
        sql = bronze.build_insert_sql("bronze.api_laps", bronze.RACE_KEY_COLUMNS)
        self.assertIn("INSERT INTO bronze.api_laps (season, round, page_offset, payload)", sql)
        self.assertIn("VALUES (%s, %s, %s, %s)", sql)
        self.assertIn("ON CONFLICT (season, round, page_offset) DO UPDATE SET", sql)
        self.assertIn("payload = EXCLUDED.payload", sql)
        self.assertIn("ingested_at = now()", sql)

    def test_per_season_table_has_no_round(self):
        sql = bronze.build_insert_sql("bronze.api_races", bronze.SEASON_KEY_COLUMNS)
        self.assertIn("INSERT INTO bronze.api_races (season, page_offset, payload)", sql)
        self.assertIn("VALUES (%s, %s, %s)", sql)
        self.assertIn("ON CONFLICT (season, page_offset)", sql)
        self.assertNotIn("round", sql)


class GetRowValuesTests(unittest.TestCase):
    def test_race_message(self):
        values = bronze.get_row_values(race_message(round_=3, offset="200"), bronze.RACE_KEY_COLUMNS)
        self.assertEqual(values[:3], [2099, 3, 200])
        self.assertEqual(values[3].adapted, page("200"))

    def test_season_message(self):
        values = bronze.get_row_values(season_message(offset="0"), bronze.SEASON_KEY_COLUMNS)
        self.assertEqual(values[:2], [2099, 0])
        self.assertEqual(values[2].adapted, page("0"))


class ConsumeApiToBronzeTests(unittest.TestCase):
    def setUp(self):
        self.conn = mock.MagicMock()
        self.cursor = self.conn.cursor.return_value.__enter__.return_value
        patches = [
            mock.patch.object(bronze, "get_connection", return_value=self.conn),
            mock.patch.object(bronze, "create_api_topics"),
        ]
        self.mocks = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        self.create_topics = self.mocks[1]

    def fake_consume(self, messages_by_topic):
        """Stands for consume_messages: gives the handler the messages of the topic."""
        self.calls = []

        def fake(topic, group, handler):
            self.calls.append((topic, group))
            for message in messages_by_topic.get(topic, []):
                handler(message)
            return len(messages_by_topic.get(topic, []))

        return fake

    def run_with(self, messages_by_topic):
        fake = self.fake_consume(messages_by_topic)
        with mock.patch.object(bronze, "consume_messages", side_effect=fake):
            return bronze.consume_api_to_bronze()

    def test_every_message_is_inserted_and_committed(self):
        counts = self.run_with({
            config.KAFKA_API_TOPICS["laps"]: [race_message("laps", 1, "0"), race_message("laps", 1, "100")],
            config.KAFKA_API_TOPICS["results"]: [race_message("results", 1, "0")],
            config.KAFKA_API_SEASON_TOPICS["races"]: [season_message("0")],
        })

        self.assertEqual(counts["laps"], 2)
        self.assertEqual(counts["results"], 1)
        self.assertEqual(counts["races"], 1)
        self.assertEqual(counts["pitstops"], 0)
        self.assertEqual(self.cursor.execute.call_count, 4)
        self.assertEqual(self.conn.commit.call_count, 4)

        inserted_into = [c.args[0].split("\n")[0] for c in self.cursor.execute.call_args_list]
        self.assertIn("INSERT INTO bronze.api_laps", inserted_into[0])
        self.assertIn("INSERT INTO bronze.api_laps", inserted_into[1])
        self.assertIn("INSERT INTO bronze.api_results", inserted_into[2])
        self.assertIn("INSERT INTO bronze.api_races", inserted_into[3])
        # second laps page has key (2099, 1, 100)
        self.assertEqual(self.cursor.execute.call_args_list[1].args[1][:3], [2099, 1, 100])

    def test_all_api_topics_are_read_with_the_bronze_group(self):
        self.run_with({})
        expected_topics = [*config.KAFKA_API_TOPICS.values(), *config.KAFKA_API_SEASON_TOPICS.values()]
        self.assertEqual([topic for topic, _ in self.calls], expected_topics)
        self.assertEqual({group for _, group in self.calls}, {config.KAFKA_API_BRONZE_CONSUMER_GROUP})

    def test_topics_are_created_before_reading(self):
        self.run_with({})
        self.create_topics.assert_called_once_with()

    def test_every_endpoint_has_a_bronze_table(self):
        endpoints = [*config.KAFKA_API_TOPICS, *config.KAFKA_API_SEASON_TOPICS]
        self.assertEqual(set(endpoints), set(config.BRONZE_API_TABLES))

    def test_connection_is_closed_after_success(self):
        self.run_with({})
        self.conn.close.assert_called_once_with()

    def test_failed_insert_is_rolled_back_and_raised(self):
        self.cursor.execute.side_effect = RuntimeError("database down")
        with self.assertRaises(RuntimeError):
            self.run_with({config.KAFKA_API_TOPICS["laps"]: [race_message()]})
        self.conn.rollback.assert_called_once_with()
        self.conn.commit.assert_not_called()
        self.conn.close.assert_called_once_with()

    def test_message_without_valid_offset_is_not_inserted(self):
        broken = {"season": 2099, "round": 1, "endpoint": "laps", "page": {"MRData": {}}}
        with self.assertRaises(ValueError):
            self.run_with({config.KAFKA_API_TOPICS["laps"]: [broken]})
        self.cursor.execute.assert_not_called()
        self.conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()