"""Turn Jolpica-F1 API answers into flat rows with the column names of silver.csv_f1.

Input: the list of pages returned by client.fetch_all_pages (one parsed JSON per page).
Output: a list of dicts, one per row, with Python values (int, Decimal, date, datetime,
str or None) and the same column names as in SILVER_COLUMNS (config/config.py).

Not done here, on purpose:
- numeric ids (raceid, driverid, constructorid, circuitid, statusid): the rows carry the
  *ref columns and the status text, the ids are added later;
- joining laps, pit stops and results into the wide silver shape;
- columns that the endpoint does not return (for example fp1_date or the standings).
"""

from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

MILLISECONDS_PER_SECOND = 1000
MILLISECONDS_PER_MINUTE = 60 * MILLISECONDS_PER_SECOND
MILLISECONDS_PER_HOUR = 60 * MILLISECONDS_PER_MINUTE
MAX_TIME_PARTS = 3  # hours:minutes:seconds
UTC_SUFFIX = "Z"  # the API writes the race time in UTC, e.g. '15:00:00Z'


def parse_time_ms(text):
    """Convert an API time to whole milliseconds.

    '1:35.123' -> 95123, '22.456' -> 22456, '1:02:03.500' -> 3723500.
    Returns None for None or an empty string and raises ValueError for anything else
    that is not a time. Seconds are parsed as a decimal number, not a float, so
    '22.456' does not become 22455.999...
    """
    if text is None or text == "":
        return None
    parts = text.strip().split(":")
    if len(parts) > MAX_TIME_PARTS:
        raise ValueError(f"Not a time: {text!r}")
    try:
        seconds = Decimal(parts[-1])
        whole_units = [int(p) for p in parts[:-1]]
    except (InvalidOperation, ValueError):
        raise ValueError(f"Not a time: {text!r}") from None

    milliseconds = int((seconds * MILLISECONDS_PER_SECOND).to_integral_value(ROUND_HALF_UP))
    # parts before the seconds are minutes, then hours (read from the right)
    for value, factor in zip(reversed(whole_units), (MILLISECONDS_PER_MINUTE, MILLISECONDS_PER_HOUR)):
        milliseconds += value * factor
    return milliseconds


def _to_int(value):
    return None if value in (None, "") else int(value)


def _to_decimal(value):
    return None if value in (None, "") else Decimal(value)


def _to_date(value):
    return None if not value else date.fromisoformat(value)


def _race_start(race_date, race_time):
    """Return (time_races text, race_start_utc) from the API 'date' and 'time'.

    The API gives the time in UTC with a trailing Z (UTC_SUFFIX). Anything else is
    refused, because silver stores race_start_utc as UTC.
    """
    if race_date is None or not race_time:
        return None, None
    if not race_time.endswith(UTC_SUFFIX):
        raise ValueError(f"Race time is not in UTC: {race_time!r}")
    clock = race_time[:-len(UTC_SUFFIX)]
    start = datetime.fromisoformat(f"{race_date.isoformat()}T{clock}").replace(tzinfo=timezone.utc)
    return clock, start


def _iter_races(pages):
    for page in pages:
        yield from page["MRData"]["RaceTable"]["Races"]


def flatten_laps(pages):
    """One row per (driver, lap) from laps pages.

    The pages are read timing by timing, not lap by lap, so a lap that is cut between
    two pages gives the same rows as one that is not.
    """
    rows = []
    for race in _iter_races(pages):
        year, round_ = int(race["season"]), int(race["round"])
        for lap in race.get("Laps", []):
            for timing in lap["Timings"]:
                rows.append({
                    "year": year,
                    "round": round_,
                    "driverref": timing["driverId"],
                    "lap": int(lap["number"]),
                    "position_laptimes": int(timing["position"]),
                    "milliseconds_laptimes": parse_time_ms(timing["time"]),
                })
    return rows


def flatten_pitstops(pages):
    """One row per pit stop from pit stop pages."""
    rows = []
    for race in _iter_races(pages):
        year, round_ = int(race["season"]), int(race["round"])
        for stop in race.get("PitStops", []):
            rows.append({
                "year": year,
                "round": round_,
                "driverref": stop["driverId"],
                "stop": int(stop["stop"]),
                "lap_pitstops": int(stop["lap"]),
                "milliseconds_pitstops": parse_time_ms(stop["duration"]),
            })
    return rows


def flatten_results(pages):
    """One row per driver in a race from results pages (race, circuit, driver, constructor
    and result columns of silver).

    ASSUMPTIONS, to be checked on a real answer:
    - positionorder is not in the API: it is the place in the results list (the API lists
      the drivers in finishing order);
    - position is NULL when positionText is not a number (R, D, E, N...), as in the CSV;
    - the circuit has no altitude in the API, so alt is None.
    """
    rows = []
    for race in _iter_races(pages):
        race_date = _to_date(race.get("date"))
        time_races, race_start_utc = _race_start(race_date, race.get("time"))
        circuit = race["Circuit"]
        location = circuit["Location"]

        for order, result in enumerate(race.get("Results", []), start=1):
            driver = result["Driver"]
            constructor = result["Constructor"]
            fastest = result.get("FastestLap") or {}
            position_text = result["positionText"]

            rows.append({
                # race
                "year": int(race["season"]),
                "round": int(race["round"]),
                "name_x": race["raceName"],
                "date": race_date,
                "time_races": time_races,
                "race_start_utc": race_start_utc,
                # circuit
                "circuitref": circuit["circuitId"],
                "name_y": circuit["circuitName"],
                "location": location["locality"],
                "country": location["country"],
                "lat": _to_decimal(location["lat"]),
                "lng": _to_decimal(location["long"]),
                "alt": None,
                # driver
                "driverref": driver["driverId"],
                "code": driver.get("code"),
                "forename": driver["givenName"],
                "surname": driver["familyName"],
                "dob": _to_date(driver.get("dateOfBirth")),
                "nationality": driver["nationality"],
                # constructor
                "constructorref": constructor["constructorId"],
                "name": constructor["name"],
                "nationality_constructors": constructor["nationality"],
                # result
                "positiontext": position_text,
                "position": _to_int(result["position"]) if position_text.isdigit() else None,
                "positionorder": order,
                "points": _to_decimal(result["points"]),
                "grid": _to_int(result["grid"]),
                "laps": _to_int(result["laps"]),
                "milliseconds": _to_int((result.get("Time") or {}).get("millis")),
                "fastestlap": _to_int(fastest.get("lap")),
                "rank": _to_int(fastest.get("rank")),
                "fastestlaptime_ms": parse_time_ms((fastest.get("Time") or {}).get("time")),
                "fastestlapspeed": _to_decimal((fastest.get("AverageSpeed") or {}).get("speed")),
                "status": result["status"],
            })
    return rows