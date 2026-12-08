"""HTTP client for the Open-Meteo historical weather API: pauses between requests and retries."""

import logging
import time
from http import HTTPStatus

import requests

from config import (
    API_BACKOFF_BASE_SECONDS,
    API_MAX_RETRIES,
    API_RETRY_STATUS_CODES,
    API_TIMEOUT_SECONDS,
    WEATHER_API_URL,
    WEATHER_HOURLY_VARIABLES,
    WEATHER_REQUEST_DELAY_SECONDS,
    WEATHER_TIMEZONE,
)
from f1_api.client import ApiError

log = logging.getLogger(__name__)

# Time of the last request, used to keep a pause between two requests.
_last_request_time = 0.0


def _wait_for_turn():
    """Sleep so that at least WEATHER_REQUEST_DELAY_SECONDS pass between two requests."""
    global _last_request_time
    wait = WEATHER_REQUEST_DELAY_SECONDS - (time.monotonic() - _last_request_time)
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


def fetch_day_weather(lat, lng, day):
    """Return the Open-Meteo answer with hourly weather (UTC) for one place and one day.

    lat and lng are the coordinates of the circuit, day is a date (or an ISO date string).
    The answer holds 24 hourly values for every variable in WEATHER_HOURLY_VARIABLES.

    Retries on timeouts, connection errors, an answer that is not valid JSON and the
    statuses in API_RETRY_STATUS_CODES (429 and 5xx) with a growing wait:
    API_BACKOFF_BASE_SECONDS ** attempt, or the Retry-After header when the server sends one.
    Other errors (for example 400 for a bad coordinate) are raised at once.
    After API_MAX_RETRIES failed attempts raises ApiError. A 200 answer without
    hourly data raises ApiError too, so a bad answer never reaches the bronze table.
    """
    params = {
        "latitude": lat,
        "longitude": lng,
        "start_date": str(day),
        "end_date": str(day),
        "hourly": ",".join(WEATHER_HOURLY_VARIABLES),
        "timezone": WEATHER_TIMEZONE,
    }

    for attempt in range(1, API_MAX_RETRIES + 1):
        _wait_for_turn()
        retry_after = None
        try:
            response = requests.get(WEATHER_API_URL, params=params, timeout=API_TIMEOUT_SECONDS)
        except (requests.Timeout, requests.ConnectionError) as exc:
            reason = type(exc).__name__
        else:
            if response.status_code == HTTPStatus.OK:
                try:
                    data = response.json()
                except requests.exceptions.JSONDecodeError:
                    # 200 but the body is not JSON (for example an HTML error page).
                    reason = "invalid JSON"
                else:
                    if "time" not in data.get("hourly", {}):
                        raise ApiError(f"{WEATHER_API_URL} returned no hourly data for {params}")
                    return data
            elif response.status_code not in API_RETRY_STATUS_CODES:
                response.raise_for_status()
                raise ApiError(f"{WEATHER_API_URL} returned HTTP {response.status_code}")
            else:
                reason = f"HTTP {response.status_code}"
                retry_after = _retry_after_seconds(response)

        if attempt == API_MAX_RETRIES:
            raise ApiError(f"{WEATHER_API_URL} failed after {attempt} attempts ({reason})")

        delay = retry_after if retry_after is not None else API_BACKOFF_BASE_SECONDS ** attempt
        log.warning(
            "%s failed (%s), attempt %d of %d, waiting %.1f s",
            WEATHER_API_URL, reason, attempt, API_MAX_RETRIES, delay,
        )
        time.sleep(delay)