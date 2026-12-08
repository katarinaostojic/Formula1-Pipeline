"""Tests for the Open-Meteo client (f1_weather/client.py). No network: requests.get and the
sleeps are replaced.

Run (tests/ is not mounted in the container, so the file is sent through stdin):
    docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config airflow-scheduler python - < tests/weather/test_weather_client.py
"""

import unittest
from datetime import date
from http import HTTPStatus
from unittest import mock

import requests

import config
from f1_api.client import ApiError
from f1_weather import client

HOURLY = {"time": ["2099-03-01T00:00"], "precipitation": [0.0]}


def fake_response(status=HTTPStatus.OK, body=None, headers=None):
    response = mock.MagicMock()
    response.status_code = status
    response.headers = headers or {}
    response.json.return_value = {"hourly": HOURLY} if body is None else body
    return response


class FetchDayWeatherTests(unittest.TestCase):
    def setUp(self):
        patches = [
            mock.patch.object(client.requests, "get"),
            mock.patch.object(client, "_wait_for_turn"),
            mock.patch.object(client.time, "sleep"),
        ]
        self.mocks = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        self.get, _, self.sleep = self.mocks

    def fetch(self):
        return client.fetch_day_weather(52.3888, 4.54092, date(2099, 3, 1))

    def test_request_asks_for_one_day_in_utc(self):
        self.get.return_value = fake_response()
        self.assertEqual(self.fetch(), {"hourly": HOURLY})

        args, kwargs = self.get.call_args
        self.assertEqual(args, (config.WEATHER_API_URL,))
        self.assertEqual(kwargs["timeout"], config.API_TIMEOUT_SECONDS)
        self.assertEqual(
            kwargs["params"],
            {
                "latitude": 52.3888,
                "longitude": 4.54092,
                "start_date": "2099-03-01",
                "end_date": "2099-03-01",
                "hourly": ",".join(config.WEATHER_HOURLY_VARIABLES),
                "timezone": "UTC",
            },
        )

    def test_retry_status_is_repeated_with_a_growing_wait(self):
        for status in config.API_RETRY_STATUS_CODES:
            with self.subTest(status=status):
                self.get.reset_mock()
                self.sleep.reset_mock()
                self.get.side_effect = [fake_response(status), fake_response(status), fake_response()]

                self.assertEqual(self.fetch(), {"hourly": HOURLY})

                self.assertEqual(self.get.call_count, 3)
                waits = [c.args[0] for c in self.sleep.call_args_list]
                self.assertEqual(
                    waits, [config.API_BACKOFF_BASE_SECONDS ** 1, config.API_BACKOFF_BASE_SECONDS ** 2]
                )

    def test_retry_after_header_is_used_when_there_is_one(self):
        self.get.side_effect = [
            fake_response(HTTPStatus.TOO_MANY_REQUESTS, headers={"Retry-After": "7"}),
            fake_response(),
        ]
        self.fetch()
        self.sleep.assert_called_once_with(7.0)

    def test_timeout_connection_error_and_invalid_json_are_repeated(self):
        bad_json = fake_response()
        bad_json.json.side_effect = requests.exceptions.JSONDecodeError("bad", "<html>", 0)
        failures = {
            "timeout": requests.Timeout(),
            "connection error": requests.ConnectionError(),
            "invalid JSON": bad_json,
        }
        for name, failure in failures.items():
            with self.subTest(failure=name):
                self.get.reset_mock()
                self.get.side_effect = [failure, fake_response()]
                self.assertEqual(self.fetch(), {"hourly": HOURLY})
                self.assertEqual(self.get.call_count, 2)

    def test_gives_up_after_the_maximum_number_of_attempts(self):
        self.get.return_value = fake_response(HTTPStatus.SERVICE_UNAVAILABLE)
        with self.assertRaises(ApiError):
            self.fetch()
        self.assertEqual(self.get.call_count, config.API_MAX_RETRIES)
        # No wait after the last attempt.
        self.assertEqual(self.sleep.call_count, config.API_MAX_RETRIES - 1)

    def test_other_errors_are_raised_at_once(self):
        response = fake_response(HTTPStatus.BAD_REQUEST)
        response.raise_for_status.side_effect = requests.HTTPError("400")
        self.get.return_value = response
        with self.assertRaises(requests.HTTPError):
            self.fetch()
        self.assertEqual(self.get.call_count, 1)
        self.sleep.assert_not_called()

    def test_answer_without_hourly_data_is_an_error_and_is_not_repeated(self):
        for name, body in {"no hourly": {}, "hourly without time": {"hourly": {}}}.items():
            with self.subTest(case=name):
                self.get.reset_mock()
                self.get.return_value = fake_response(body=body)
                with self.assertRaises(ApiError):
                    self.fetch()
                self.assertEqual(self.get.call_count, 1)


if __name__ == "__main__":
    unittest.main()