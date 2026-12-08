import os
from pathlib import Path
from http import HTTPStatus

# Project root: this file lives in <root>/config/, so two levels up
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Paths
DDL_DIR = PROJECT_ROOT / "sql" / "ddl"
DATA_DIR = PROJECT_ROOT / "data"

# JDBC (Spark -> Postgres)
JDBC_PACKAGE = "org.postgresql:postgresql:42.7.14"
JDBC_DRIVER_CLASS = "org.postgresql.Driver"
JDBC_BATCH_SIZE = 10000

# Spark
SPARK_MASTER = "local[*]"
SPARK_IVY_DIR = "/tmp/.ivy2"

# Bronze
CSV_FILE_NAME = "formula1DataEngineeringDataset.csv"
BRONZE_TABLE = "bronze.csv_f1"
BRONZE_STAGING_TABLE = "bronze.csv_f1_staging"

# Bronze: one table per API topic, same keys as KAFKA_API_TOPICS and KAFKA_API_SEASON_TOPICS.
# One row is one Kafka message (one API page), stored as it came.
BRONZE_API_TABLES = {
    "laps": "bronze.api_laps",
    "pitstops": "bronze.api_pitstops",
    "results": "bronze.api_results",
    "driverstandings": "bronze.api_driver_standings",
    "constructorstandings": "bronze.api_constructor_standings",
    "races": "bronze.api_races",
}

# Bronze: the weather table is not a Kafka topic, so it is not in BRONZE_API_TABLES.
BRONZE_WEATHER_TABLE = "bronze.api_weather"

# Silver: one table per API endpoint, only new races (see f1_api/silver.py).
SILVER_API_TABLES = {
    "driverstandings": "silver.api_driver_standings",
    "constructorstandings": "silver.api_constructor_standings",
    "laps": "silver.api_laps",
    "pitstops": "silver.api_pitstops",
    "results": "silver.api_results",
    "races": "silver.api_races",
}
SILVER_API_KEYS = {
    "driverstandings": ["year", "round", "driverref"],
    "constructorstandings": ["year", "round", "constructorref"],
    "laps": ["year", "round", "driverref", "lap"],
    "pitstops": ["year", "round", "driverref", "stop"],
    "results": ["year", "round", "driverref"],
    "races": ["year", "round"],
}

# Columns that every API silver table has (the same names and order as the DDL and the builder).
SILVER_API_COLUMNS = {
    "driverstandings": ["year", "round", "driverref", "points", "position", "wins"],
    "constructorstandings": ["year", "round", "constructorref", "points", "position", "wins"],
    "laps": [
        "year", "round", "driverref", "lap", "position_laptimes", "milliseconds_laptimes",
    ],
    "pitstops": [
        "year", "round", "driverref", "stop", "lap_pitstops", "milliseconds_pitstops",
    ],
    "results": [
        "year", "round", "name_x", "date", "race_start_utc",
        "circuitref", "name_y", "location", "country", "lat", "lng",
        "driverref", "code", "forename", "surname", "dob", "nationality",
        "constructorref", "name", "nationality_constructors",
        "positiontext", "position", "positionorder", "points", "grid", "laps",
        "milliseconds", "fastestlap", "rank", "fastestlaptime_ms", "fastestlapspeed", "status",
    ],
    "races": ["year", "round", "fp1_date", "fp2_date", "fp3_date", "quali_date", "sprint_date"],
}

# Silver: the weather table is not an API topic, so it is not in the SILVER_API_* dictionaries.
SILVER_WEATHER_TABLE = "silver.weather"
SILVER_WEATHER_KEYS = ["year", "round", "hour_utc"]
SILVER_WEATHER_COLUMNS = [
    "year", "round", "hour_utc", "temperature_c", "humidity_pct",
    "precipitation_mm", "rain_mm", "wind_speed_kmh", "wind_gust_kmh",
]

# Silver
SILVER_TABLE = "silver.csv_f1"
SILVER_STAGING_TABLE = "silver.csv_f1_staging"
SILVER_KEY_COLUMNS = ["raceid", "driverid", "lap", "stop"]

# Silver columns in the order of sql/ddl/02_silver.sql: (name, Spark type).
# Bronze is all text, so every column is cast from string to this type.
SILVER_COLUMNS = [
    # Result
    ("resultid", "int"),
    ("raceid", "int"),
    ("driverid", "int"),
    ("constructorid", "int"),
    ("grid", "int"),
    ("position", "int"),
    ("positiontext", "string"),
    ("positionorder", "int"),
    ("points", "decimal(4,1)"),
    ("laps", "int"),
    ("milliseconds", "int"),
    ("fastestlap", "int"),
    ("rank", "int"),                 # 0 in the source becomes NULL
    ("fastestlaptime_ms", "int"),    # derived from the text column fastestlaptime
    ("fastestlapspeed", "decimal(6,3)"),
    ("statusid", "int"),
    # Race
    ("year", "int"),
    ("round", "int"),
    ("circuitid", "int"),
    ("name_x", "string"),
    ("date", "date"),
    ("time_races", "string"),        # TIME in Postgres, see stringtype in f1_silver.py
    ("race_start_utc", "timestamp"), # derived: date + time_races (UTC), timestamptz in Postgres
    ("fp1_date", "date"),
    ("fp2_date", "date"),
    ("fp3_date", "date"),
    ("quali_date", "date"),
    ("sprint_date", "date"),
    # Circuit
    ("circuitref", "string"),
    ("name_y", "string"),
    ("location", "string"),
    ("country", "string"),
    ("lat", "decimal(9,6)"),
    ("lng", "decimal(9,6)"),
    ("alt", "int"),
    # Driver
    ("driverref", "string"),
    ("code", "string"),
    ("forename", "string"),
    ("surname", "string"),
    ("dob", "date"),
    ("nationality", "string"),
    # Constructor
    ("constructorref", "string"),
    ("name", "string"),
    ("nationality_constructors", "string"),
    # Lap
    ("lap", "int"),
    ("position_laptimes", "int"),
    ("milliseconds_laptimes", "int"),
    # Pit stop
    ("stop", "int"),
    ("lap_pitstops", "int"),
    ("milliseconds_pitstops", "int"),
    # Driver standings
    ("driverstandingsid", "int"),
    ("points_driverstandings", "decimal(5,1)"),
    ("position_driverstandings", "int"),
    ("wins", "int"),
    # Constructor standings
    ("constructorstandingsid", "int"),
    ("points_constructorstandings", "decimal(5,1)"),
    ("position_constructorstandings", "int"),
    ("wins_constructorstandings", "int"),
    # Status
    ("status", "string"),
]

# Silver columns that are built from other bronze columns instead of being copied:
# silver column -> bronze columns it is built from (used by the schema check of bronze).
SILVER_DERIVED_COLUMNS = {
    "fastestlaptime_ms": ["fastestlaptime"],
    "race_start_utc": ["date", "time_races"],
}

# Columns that Spark reads from silver.csv_f1 with a different type than the one above.
# Spark reads the Postgres TIME column as a timestamp (on 1970-01-01).
SILVER_READ_TYPE_OVERRIDES = {
    "time_races": "timestamp",
}

# Gold
GOLD_SCHEMA = "gold"
DIM_DATE_START = "1969-01-01"  # earliest driver date of birth

# Gold tables as sql/ddl/03_gold.sql creates them: the columns of every table with their
# Postgres types and its primary key. Types are written the way Postgres prints them
# ("integer", "character varying", "numeric(9,6)", "timestamp with time zone"...).
# The gold load checks that this matches the real table in Postgres and that the builder
# in f1_gold.py makes exactly these columns; the load stops if anything differs.
# If 03_gold.sql changes, change this too (and the other way round).
GOLD_TABLES = {
    "dim_date": {
        "columns": {
            "full_date": "date",
            "year": "integer",
            "month": "integer",
            "day": "integer",
            "quarter": "integer",
            "day_of_week": "integer",
        },
        "primary_key": ["full_date"],
    },
    "dim_circuit": {
        "columns": {
            "circuit_id": "integer",
            "circuit_ref": "character varying",
            "circuit_name": "character varying",
            "location": "character varying",
            "country": "character varying",
            "lat": "numeric(9,6)",
            "lng": "numeric(9,6)",
            "alt": "integer",
        },
        "primary_key": ["circuit_id"],
    },
    "dim_driver": {
        "columns": {
            "driver_id": "integer",
            "driver_ref": "character varying",
            "code": "character varying(3)",
            "forename": "character varying",
            "surname": "character varying",
            "dob": "date",
            "nationality": "character varying",
        },
        "primary_key": ["driver_id"],
    },
    "dim_constructor": {
        "columns": {
            "constructor_id": "integer",
            "constructor_ref": "character varying",
            "name": "character varying",
            "nationality": "character varying",
        },
        "primary_key": ["constructor_id"],
    },
    "dim_status": {
        "columns": {
            "status_id": "integer",
            "status": "character varying",
            "status_group": "character varying",
        },
        "primary_key": ["status_id"],
    },
    "dim_race": {
        "columns": {
            "race_id": "integer",
            "circuit_id": "integer",
            "race_date": "date",
            "year": "integer",
            "round": "integer",
            "race_name": "character varying",
            "race_start_utc": "timestamp with time zone",
            "fp1_date": "date",
            "fp2_date": "date",
            "fp3_date": "date",
            "quali_date": "date",
            "sprint_date": "date",
        },
        "primary_key": ["race_id"],
    },
    "fact_race_result": {
        "columns": {
            "race_id": "integer",
            "driver_id": "integer",
            "constructor_id": "integer",
            "status_id": "integer",
            "grid": "integer",
            "position": "integer",
            "position_text": "character varying(2)",
            "position_order": "integer",
            "points": "numeric(4,1)",
            "laps": "integer",
            "milliseconds": "integer",
            "fastest_lap": "integer",
            "rank": "integer",
            "fastest_lap_time_ms": "integer",
            "fastest_lap_speed": "numeric(6,3)",
        },
        "primary_key": ["race_id", "driver_id"],
    },
    "fact_lap_time": {
        "columns": {
            "race_id": "integer",
            "driver_id": "integer",
            "lap": "integer",
            "position": "integer",
            "milliseconds": "integer",
        },
        "primary_key": ["race_id", "driver_id", "lap"],
    },
    "fact_pit_stop": {
        "columns": {
            "race_id": "integer",
            "driver_id": "integer",
            "stop": "integer",
            "lap": "integer",
            "duration_ms": "integer",
            "is_red_flag": "boolean",
        },
        "primary_key": ["race_id", "driver_id", "stop"],
    },
    "fact_driver_standings": {
        "columns": {
            "race_id": "integer",
            "driver_id": "integer",
            "points": "numeric(5,1)",
            "position": "integer",
            "wins": "integer",
        },
        "primary_key": ["race_id", "driver_id"],
    },
    "fact_constructor_standings": {
        "columns": {
            "race_id": "integer",
            "constructor_id": "integer",
            "points": "numeric(5,1)",
            "position": "integer",
            "wins": "integer",
        },
        "primary_key": ["race_id", "constructor_id"],
    },
    "fact_race_weather": {
        "columns": {
            "race_id": "integer",
            "hours": "integer",
            "avg_temperature_c": "numeric(4,1)",
            "avg_humidity_pct": "numeric(4,1)",
            "total_precipitation_mm": "numeric(5,1)",
            "avg_wind_speed_kmh": "numeric(5,1)",
            "max_wind_gust_kmh": "numeric(5,1)",
            "is_rain": "boolean",
        },
        "primary_key": ["race_id"],
    },
}

# Primary key of every gold table, used by the upsert (taken from GOLD_TABLES).
GOLD_KEYS = {table: spec["primary_key"] for table, spec in GOLD_TABLES.items()}

# fact_pit_stop.is_red_flag: the source has no data about race interruptions, so the flag is
# derived. A stop is flagged if it lasts at least RED_FLAG_PIT_STOP_MS and, in the same race,
# at least RED_FLAG_MIN_DRIVERS different drivers have such a long stop (a red flag stops
# the whole field, a single long stop is something else). Chosen from the distribution of
# pit stop durations: no stop lasts between about 2.7 and 6.5 minutes.
RED_FLAG_PIT_STOP_MS = 300000  # 5 minutes
RED_FLAG_MIN_DRIVERS = 10
# fact_race_weather.is_rain: a race is a rain race if the rain during the race adds up to at
# least this much (the API gives precipitation with 0.1 mm precision).
RAIN_MIN_PRECIPITATION_MM = 0.1

# dim_status: our own grouping of the 65 statuses (not in the source data).
# Written as group -> statuses; f1_gold.py turns it into a status -> group lookup.
# '+N Lap(s)' statuses are not listed: they are matched by LAPPED_STATUS_PATTERN.
LAPPED_GROUP = "Lapped"
LAPPED_STATUS_PATTERN = r"^\+\d+ Laps?$"
# The group for statuses that do not fit a specific group. It is also the group of
# any status that is missing from STATUS_GROUPS (the load logs a warning with its name).
OTHER_STATUS_GROUP = "Other"

STATUS_GROUPS = {
    "Finished": ["Finished"],
    "Collision and damage": [
        "Accident", "Collision", "Collision damage", "Spun off", "Damage",
    ],
    "Engine, fuel, cooling": [
        "Engine", "Power Unit", "Turbo", "ERS", "Overheating", "Radiator",
        "Oil leak", "Fuel pump", "Fuel pressure", "Water pressure", "Oil pressure",
        "Water leak", "Fuel leak", "Water pump", "Out of fuel", "Exhaust",
        "Cooling system", "Throttle", "Power loss", "Pneumatics",
    ],
    "Gearbox and drivetrain": [
        "Gearbox", "Transmission", "Clutch", "Differential", "Driveshaft", "Drivetrain",
    ],
    "Chassis, brakes, aerodynamics": [
        "Brakes", "Suspension", "Steering", "Hydraulics", "Front wing", "Rear wing",
        "Brake duct", "Undertray", "Seat", "Vibrations",
    ],
    "Tyres and wheels": ["Tyre", "Puncture", "Wheel", "Wheel nut"],
    "Electrical": ["Electrical", "Electronics", "Alternator", "Battery"],
    "Administrative": ["Disqualified", "Excluded", "Withdrew", "Illness"],
    OTHER_STATUS_GROUP: ["Mechanical", "Technical", "Retired"],
}

# Kafka
# Broker address. Inside the Docker network the broker is reachable as kafka:9092
# (INTERNAL listener). From the host (WSL) use localhost:29092 (EXTERNAL listener)
# by setting the KAFKA_BOOTSTRAP_SERVERS env variable.
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Test topic used to verify that producer and consumer talk to each other.
KAFKA_HELLO_TOPIC = "f1.hello"

# Topic settings. One partition is enough: message order and parallel consumers are
# not needed. Replication factor 1 because there is one broker.
KAFKA_TOPIC_PARTITIONS = 1
KAFKA_TOPIC_REPLICATION_FACTOR = 1

# Consumer group. Kafka remembers the last committed offset per group, so a second run
# of the consumer does not read the same messages again.
KAFKA_HELLO_CONSUMER_GROUP = "f1-hello-consumer"

# The consumer stops when no new message arrives for this many seconds, so it can run as
# a normal Airflow task that finishes instead of running forever.
KAFKA_CONSUMER_IDLE_TIMEOUT_SECONDS = 10

# How long a single poll() call waits for a message.
KAFKA_POLL_TIMEOUT_SECONDS = 1.0

# How long the producer waits for the broker to confirm all messages.
KAFKA_FLUSH_TIMEOUT_SECONDS = 30

# API (Jolpica-F1, Ergast compatible)
API_BASE_URL = "https://api.jolpi.ca/ergast/f1"

# A request that gets no answer is dropped after this many seconds.
API_TIMEOUT_SECONDS = 30

# Pause between two requests. The real rate limit is not confirmed yet (unofficial sources
# say about 4 requests per second and 200 to 500 per hour), so this is on the safe side.
API_REQUEST_DELAY_SECONDS = 8.0

# Retries: a failed request (timeout, connection error, 429 or 5xx) is repeated up to
# API_MAX_RETRIES attempts in total, waiting API_BACKOFF_BASE_SECONDS ** attempt seconds.
API_MAX_RETRIES = 5
API_BACKOFF_BASE_SECONDS = 2
API_RETRY_STATUS_CODES = (
    HTTPStatus.TOO_MANY_REQUESTS,
    HTTPStatus.INTERNAL_SERVER_ERROR,
    HTTPStatus.BAD_GATEWAY,
    HTTPStatus.SERVICE_UNAVAILABLE,
    HTTPStatus.GATEWAY_TIMEOUT,
)

# Records per page (offset paging). Raise it only after checking on a real answer that the
# server accepts it: fewer pages mean fewer requests.
API_PAGE_LIMIT = 100

# Open-Meteo historical weather API (no API key). Retries and timeouts reuse the API_* constants above.
WEATHER_API_URL = "https://archive-api.open-meteo.com/v1/archive"
WEATHER_REQUEST_DELAY_SECONDS = 0.2
WEATHER_TIMEZONE = "UTC"
WEATHER_HOURLY_VARIABLES = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "wind_speed_10m",
    "wind_gusts_10m",
)

# API topics: one topic per kind of data (one partition each, see KAFKA_TOPIC_PARTITIONS).
# Endpoints fetched once per race. The key is also the endpoint name in the API url:
# <season>/<round>/<endpoint>.json
KAFKA_API_TOPICS = {
    "laps": "f1.api.laps",
    "pitstops": "f1.api.pitstops",
    "results": "f1.api.results",
    "driverstandings": "f1.api.driverstandings",
    "constructorstandings": "f1.api.constructorstandings",
}
# Endpoints fetched once per season: <season>/<endpoint>.json
KAFKA_API_SEASON_TOPICS = {
    "races": "f1.api.races",
}
KAFKA_API_CONSUMER_GROUP = "f1-api-consumer"
# The bronze loader has its own group, so it keeps its own offsets.
KAFKA_API_BRONZE_CONSUMER_GROUP = "f1-api-bronze-consumer"