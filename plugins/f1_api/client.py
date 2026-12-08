"""HTTP client for the Jolpica-F1 API: pauses between requests, retries and paging."""

import logging
import time
from http import HTTPStatus

import requests

from config import (
    API_BACKOFF_BASE_SECONDS,
    API_BASE_URL,
    API_MAX_RETRIES,
    API_PAGE_LIMIT,
    API_REQUEST_DELAY_SECONDS,
    API_RETRY_STATUS_CODES,
    API_TIMEOUT_SECONDS,
)

log = logging.getLogger(__name__)

# Time of the last request, used to keep a pause between two requests.
_last_request_time = 0.0


class ApiError(RuntimeError):
    """The API did not return a usable answer after all retries."""


def _wait_for_turn():
    """Sleep so that at least API_REQUEST_DELAY_SECONDS pass between two requests."""
    global _last_request_time
    wait = API_REQUEST_DELAY_SECONDS - (time.monotonic() - _last_request_time)
    if wait > 0:
        time.sleep(wait)
    _last_request_time = time.monotonic()


def _retry_after_seconds(response):
    """Seconds from the Retry-After header, or None (a date value is not supported)."""
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def fetch_json(path, params=None):
    """GET <API_BASE_URL>/<path>.json and return the parsed JSON.

    Retries on timeouts, connection errors, an answer that is not valid JSON and the
    statuses in API_RETRY_STATUS_CODES (429 and 5xx) with a growing wait: API_BACKOFF_BASE_SECONDS ** attempt, or the
    Retry-After header when the server sends one. Other errors (for example 404) are
    raised at once. After API_MAX_RETRIES failed attempts raises ApiError.
    """
    url = f"{API_BASE_URL}/{path.strip('/')}.json"

    for attempt in range(1, API_MAX_RETRIES + 1):
        _wait_for_turn()
        retry_after = None
        try:
            response = requests.get(url, params=params, timeout=API_TIMEOUT_SECONDS)
        except (requests.Timeout, requests.ConnectionError) as exc:
            reason = type(exc).__name__
        else:
            if response.status_code == HTTPStatus.OK:
                try:
                    return response.json()
                except requests.exceptions.JSONDecodeError:
                    # 200 but the body is not JSON (for example an HTML error page).
                    reason = "invalid JSON"
            elif response.status_code not in API_RETRY_STATUS_CODES:
                response.raise_for_status()
                raise ApiError(f"{url} returned HTTP {response.status_code}")
            else:
                reason = f"HTTP {response.status_code}"
                retry_after = _retry_after_seconds(response)

        if attempt == API_MAX_RETRIES:
            raise ApiError(f"{url} failed after {attempt} attempts ({reason})")

        delay = retry_after if retry_after is not None else API_BACKOFF_BASE_SECONDS ** attempt
        log.warning(
            "%s failed (%s), attempt %d of %d, waiting %.1f s",
            url, reason, attempt, API_MAX_RETRIES, delay,
        )
        time.sleep(delay)


def fetch_all_pages(path, limit=API_PAGE_LIMIT):
    """Fetch every page of <path> and return the list of responses (one per page).

    The offset moves by the limit the server really used (MRData.limit), not the one we
    asked for, so a server that caps a larger limit does not make us skip records.
    Merging the pages into rows is the job of the processing functions.
    """
    pages = []
    offset = 0
    while True:
        page = fetch_json(path, {"limit": limit, "offset": offset})
        pages.append(page)

        mr_data = page["MRData"]
        total = int(mr_data["total"])
        used_limit = int(mr_data["limit"])
        if used_limit <= 0:
            raise ApiError(f"{path}: the server returned limit {used_limit}")

        offset += used_limit
        if offset >= total:
            return pages