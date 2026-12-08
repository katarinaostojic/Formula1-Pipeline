-- Gold layer: star schema (fact constellation) for reporting.
-- Built from silver.csv_f1: this is where the data is split into tables,
-- deduplicated by entity and linked with keys. Natural keys only, no surrogate keys.
-- Source of truth: docs/f1_model.dbml.
-- Tables are created in dependency order (referenced tables first).

-- ---------- Dimensions ----------

CREATE TABLE IF NOT EXISTS gold.dim_date (
    full_date    date PRIMARY KEY,   -- calendar from 1969-01-01 to the end of the year of the latest date in the data
    year         int NOT NULL,
    month        int NOT NULL,
    day          int NOT NULL,
    quarter      int NOT NULL,
    day_of_week  int NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_circuit (
    circuit_id    int PRIMARY KEY,
    circuit_ref   varchar NOT NULL UNIQUE,
    circuit_name  varchar NOT NULL,
    location      varchar NOT NULL,
    country       varchar NOT NULL,
    lat           numeric(9,6) NOT NULL,
    lng           numeric(9,6) NOT NULL,
    alt           int
);

CREATE TABLE IF NOT EXISTS gold.dim_driver (
    driver_id    int PRIMARY KEY,
    driver_ref   varchar NOT NULL UNIQUE,  -- same key as in the API
    code         varchar(3) NOT NULL,      -- not unique (VER, MSC, HAR)
    forename     varchar NOT NULL,
    surname      varchar NOT NULL,
    dob          date NOT NULL REFERENCES gold.dim_date (full_date),
    nationality  varchar NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_constructor (
    constructor_id   int PRIMARY KEY,
    constructor_ref  varchar NOT NULL UNIQUE,
    name             varchar NOT NULL,
    nationality      varchar NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_status (
    status_id     int PRIMARY KEY,
    status        varchar NOT NULL,
    status_group  varchar NOT NULL         -- our own grouping, not in the source
);

CREATE TABLE IF NOT EXISTS gold.dim_race (
    race_id         int PRIMARY KEY,
    circuit_id      int NOT NULL REFERENCES gold.dim_circuit (circuit_id),
    race_date       date NOT NULL REFERENCES gold.dim_date (full_date),
    year            int NOT NULL,
    round           int NOT NULL,
    race_name       varchar NOT NULL,
    race_start_utc  timestamptz NOT NULL,  -- date + time_races (UTC)
    fp1_date        date,                  -- session dates: NULL before 2021
    fp2_date        date,
    fp3_date        date,
    quali_date      date,
    sprint_date     date                   -- only a few weekends
);

-- ---------- Facts ----------

CREATE TABLE IF NOT EXISTS gold.fact_race_result (
    race_id              int NOT NULL REFERENCES gold.dim_race (race_id),
    driver_id            int NOT NULL REFERENCES gold.dim_driver (driver_id),
    constructor_id       int NOT NULL REFERENCES gold.dim_constructor (constructor_id),
    status_id            int NOT NULL REFERENCES gold.dim_status (status_id),
    grid                 int NOT NULL,        -- 0 = pit-lane start
    position             int,                 -- NULL for unclassified drivers
    position_text        varchar(2) NOT NULL, -- numbers or R, D, E, N
    position_order       int NOT NULL,
    points               numeric(4,1) NOT NULL,
    laps                 int NOT NULL,
    milliseconds         int,
    fastest_lap          int,
    rank                 int,                 -- NULL when there is no fastest lap
    fastest_lap_time_ms  int,                 -- derived from text like 1:29.187
    fastest_lap_speed    numeric(6,3),
    PRIMARY KEY (race_id, driver_id)
);

CREATE TABLE IF NOT EXISTS gold.fact_lap_time (
    race_id       int NOT NULL REFERENCES gold.dim_race (race_id),
    driver_id     int NOT NULL REFERENCES gold.dim_driver (driver_id),
    lap           int NOT NULL,
    position      int NOT NULL,
    milliseconds  int NOT NULL,
    PRIMARY KEY (race_id, driver_id, lap)
);

CREATE TABLE IF NOT EXISTS gold.fact_pit_stop (
    race_id      int NOT NULL REFERENCES gold.dim_race (race_id),
    driver_id    int NOT NULL REFERENCES gold.dim_driver (driver_id),
    stop         int NOT NULL,
    lap          int NOT NULL,
    duration_ms  int,
    is_red_flag  boolean NOT NULL DEFAULT false,  -- race interruption, row is kept
    PRIMARY KEY (race_id, driver_id, stop)
);

CREATE TABLE IF NOT EXISTS gold.fact_driver_standings (
    race_id    int NOT NULL REFERENCES gold.dim_race (race_id),
    driver_id  int NOT NULL REFERENCES gold.dim_driver (driver_id),
    points     numeric(5,1) NOT NULL,
    position   int,
    wins       int NOT NULL,
    PRIMARY KEY (race_id, driver_id)
);

CREATE TABLE IF NOT EXISTS gold.fact_constructor_standings (
    race_id         int NOT NULL REFERENCES gold.dim_race (race_id),
    constructor_id  int NOT NULL REFERENCES gold.dim_constructor (constructor_id),
    points          numeric(5,1) NOT NULL,
    position        int,
    wins            int NOT NULL,
    PRIMARY KEY (race_id, constructor_id)
);

-- Weather during the race: one row per race, from silver.weather. The hours that overlap
-- the race are used (from the start to the start + the time of the winner).
CREATE TABLE IF NOT EXISTS gold.fact_race_weather (
    race_id                 int NOT NULL REFERENCES gold.dim_race (race_id),
    hours                   int NOT NULL,   -- how many hourly values were used
    avg_temperature_c       numeric(4,1),
    avg_humidity_pct        numeric(4,1),
    total_precipitation_mm  numeric(5,1),
    avg_wind_speed_kmh      numeric(5,1),
    max_wind_gust_kmh       numeric(5,1),
    is_rain                 boolean,        -- total_precipitation_mm >= RAIN_MIN_PRECIPITATION_MM
    PRIMARY KEY (race_id)
);