"""Tests for f1_api.client. No real API calls: requests.get and time.sleep are replaced.

Run (from the project root, needs the requests package):
    PYTHONPATH=plugins:config python3 -m unittest tests.test_api_client -v
"""

import unittest
from http import HTTPStatus
from unittest import mock

import requests

from f1_api import client


def make_response(status, body=None, headers=None):
    response = mock.Mock()
    response.status_code = status
    response.headers = headers or {}
    response.json.return_value = body
    if status >= 400:
        response.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status}")
    return response


def make_invalid_json_response():
    """HTTP 200 whose body is not JSON, for example an HTML error page."""
    response = make_response(HTTPStatus.OK)
    response.json.side_effect = requests.exceptions.JSONDecodeError("Expecting value", "<html>", 0)
    return response


def page(limit, offset, total):
    return {"MRData": {"limit": str(limit), "offset": str(offset), "total": str(total)}}


class ClientTestCase(unittest.TestCase):
    def setUp(self):
        # No real waiting and no real network in any test.
        patches = [
            mock.patch.object(client.time, "sleep"),
            mock.patch.object(client, "API_REQUEST_DELAY_SECONDS", 0),
            mock.patch.object(client, "API_BASE_URL", "https://api.example/f1"),
            mock.patch.object(client, "API_MAX_RETRIES", 3),
            mock.patch.object(client, "API_BACKOFF_BASE_SECONDS", 2),
        ]
        self.sleep = patches[0].start()
        for p in patches[1:]:
            p.start()
        self.addCleanup(mock.patch.stopall)


class FetchJsonTests(ClientTestCase):
    def test_returns_json_and_builds_the_url(self):
        with mock.patch.object(client.requests, "get", return_value=make_response(HTTPStatus.OK, {"a": 1})) as get:
            result = client.fetch_json("/2099/1/laps/", {"limit": 3})
        self.assertEqual(result, {"a": 1})
        args, kwargs = get.call_args
        self.assertEqual(args[0], "https://api.example/f1/2099/1/laps.json")
        self.assertEqual(kwargs["params"], {"limit": 3})

    def test_retries_on_504_then_succeeds_with_growing_wait(self):
        responses = [make_response(HTTPStatus.GATEWAY_TIMEOUT), make_response(HTTPStatus.GATEWAY_TIMEOUT),
                     make_response(HTTPStatus.OK, {"ok": True})]
        with mock.patch.object(client.requests, "get", side_effect=responses) as get:
            result = client.fetch_json("seasons")
        self.assertEqual(result, {"ok": True})
        self.assertEqual(get.call_count, 3)
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [2, 4])

    def test_gives_up_after_max_retries(self):
        with mock.patch.object(client.requests, "get", return_value=make_response(HTTPStatus.GATEWAY_TIMEOUT)) as get:
            with self.assertRaises(client.ApiError):
                client.fetch_json("seasons")
        self.assertEqual(get.call_count, 3)

    def test_retries_on_timeout(self):
        side_effect = [requests.Timeout(), make_response(HTTPStatus.OK, {"ok": True})]
        with mock.patch.object(client.requests, "get", side_effect=side_effect) as get:
            self.assertEqual(client.fetch_json("seasons"), {"ok": True})
        self.assertEqual(get.call_count, 2)

    def test_429_uses_retry_after(self):
        responses = [make_response(HTTPStatus.TOO_MANY_REQUESTS, headers={"Retry-After": "7"}),
                     make_response(HTTPStatus.OK, {"ok": True})]
        with mock.patch.object(client.requests, "get", side_effect=responses):
            client.fetch_json("seasons")
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [7.0])

    def test_404_is_not_retried(self):
        with mock.patch.object(client.requests, "get", return_value=make_response(HTTPStatus.NOT_FOUND)) as get:
            with self.assertRaises(requests.HTTPError):
                client.fetch_json("2099/99/results")
        self.assertEqual(get.call_count, 1)

    def test_invalid_json_is_retried(self):
        responses = [make_invalid_json_response(), make_response(HTTPStatus.OK, {"ok": True})]
        with mock.patch.object(client.requests, "get", side_effect=responses) as get:
            self.assertEqual(client.fetch_json("seasons"), {"ok": True})
        self.assertEqual(get.call_count, 2)

    def test_gives_up_when_json_stays_invalid(self):
        with mock.patch.object(client.requests, "get", return_value=make_invalid_json_response()) as get:
            with self.assertRaises(client.ApiError):
                client.fetch_json("seasons")
        self.assertEqual(get.call_count, 3)


class FetchAllPagesTests(ClientTestCase):
    def test_single_page(self):
        with mock.patch.object(client, "fetch_json", return_value=page(30, 0, 6)) as fetch:
            pages = client.fetch_all_pages("2099/1/laps", limit=30)
        self.assertEqual(len(pages), 1)
        self.assertEqual(fetch.call_count, 1)

    def test_two_pages(self):
        responses = [page(4, 0, 6), page(4, 4, 6)]
        with mock.patch.object(client, "fetch_json", side_effect=responses) as fetch:
            pages = client.fetch_all_pages("2099/1/laps", limit=4)
        self.assertEqual(len(pages), 2)
        offsets = [c.args[1]["offset"] for c in fetch.call_args_list]
        self.assertEqual(offsets, [0, 4])

    def test_offset_follows_the_limit_the_server_used(self):
        # We ask for 1000, the server answers with limit 100: offsets must be 0, 100, 200.
        responses = [page(100, 0, 250), page(100, 100, 250), page(100, 200, 250)]
        with mock.patch.object(client, "fetch_json", side_effect=responses) as fetch:
            pages = client.fetch_all_pages("2099/1/laps", limit=1000)
        self.assertEqual(len(pages), 3)
        offsets = [c.args[1]["offset"] for c in fetch.call_args_list]
        self.assertEqual(offsets, [0, 100, 200])

    def test_empty_result_is_one_page(self):
        with mock.patch.object(client, "fetch_json", return_value=page(30, 0, 0)):
            self.assertEqual(len(client.fetch_all_pages("2099/1/laps")), 1)

    def test_zero_limit_from_server_is_an_error(self):
        with mock.patch.object(client, "fetch_json", return_value=page(0, 0, 10)):
            with self.assertRaises(client.ApiError):
                client.fetch_all_pages("2099/1/laps")


if __name__ == "__main__":
    unittest.main()