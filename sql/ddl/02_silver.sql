-- Silver layer: mechanical clean version of bronze.csv_f1.
-- Same grain as the CSV (one row = result x lap x pit stop), 59 columns.
-- Done here: proper types, '\N' -> NULL, 0 rank -> NULL, text lap time -> ms,
-- date + time_races -> race_start_utc (UTC), unused columns dropped.
-- Rows are unique by the primary key (checked on bronze: no duplicates).
-- Not done here: splitting into dimensions/facts, entity-level deduplication and
-- business rules (is_red_flag, status_group) - these belong to gold.
-- The primary key (raceid, driverid, lap, stop) is the minimal set of ids that identifies
-- a row; it is used by the upsert in load_silver. Relations (foreign keys) are created in gold.
-- The staging table for the upsert is not defined here: load_silver creates it before
-- each load (create_staging_table in f1_common) and drops it afterwards.
--
-- Dropped from bronze: csv_index, url_x, url_y, url, url_constructors, number,
-- number_drivers, time, time_laptimes, time_pitstops, duration, fp1_time, fp2_time,
-- fp3_time, quali_time, sprint_time, positiontext_driverstandings,
-- positiontext_constructorstandings, fastestlaptime (replaced by fastestlaptime_ms),
-- and all technical columns of bronze.

CREATE TABLE IF NOT EXISTS silver.csv_f1 (
    -- Result
    resultid                       int,
    raceid                         int,
    driverid                       int,
    constructorid                  int,
    grid                           int,
    position                       int,           -- NULL for unclassified drivers
    positiontext                   text,
    positionorder                  int,
    points                         numeric(4,1),
    laps                           int,
    milliseconds                   int,           -- NULL if not on the winner's lap
    fastestlap                     int,
    rank                           int,           -- 0 in the source becomes NULL
    fastestlaptime_ms              int,           -- derived from text like 1:29.187
    fastestlapspeed                numeric(6,3),
    statusid                       int,

    -- Race
    year                           int,
    round                          int,
    circuitid                      int,
    name_x                         text,          -- race name
    date                           date,
    time_races                     time,          -- UTC
    race_start_utc                 timestamptz,   -- date + time_races, built in silver
    fp1_date                       date,          -- session dates: NULL before 2021
    fp2_date                       date,
    fp3_date                       date,
    quali_date                     date,
    sprint_date                    date,          -- only a few weekends

    -- Circuit
    circuitref                     text,
    name_y                         text,          -- circuit name
    location                       text,
    country                        text,
    lat                            numeric(9,6),
    lng                            numeric(9,6),
    alt                            int,

    -- Driver
    driverref                      text,
    code                           text,
    forename                       text,
    surname                        text,
    dob                            date,
    nationality                    text,

    -- Constructor
    constructorref                 text,
    name                           text,
    nationality_constructors       text,

    -- Lap
    lap                            int,
    position_laptimes              int,
    milliseconds_laptimes          int,

    -- Pit stop
    stop                           int,
    lap_pitstops                   int,
    milliseconds_pitstops          int,

    -- Driver standings
    driverstandingsid              int,
    points_driverstandings         numeric(5,1),
    position_driverstandings       int,
    wins                           int,

    -- Constructor standings
    constructorstandingsid         int,
    points_constructorstandings    numeric(5,1),
    position_constructorstandings  int,
    wins_constructorstandings      int,

    status                         text,

    PRIMARY KEY (raceid, driverid, lap, stop)
);

-- API silver: one table per API topic, only new races (not in silver.csv_f1).
-- Text references only (driverref, constructorref...); gold resolves them to numeric ids.

CREATE TABLE IF NOT EXISTS silver.api_driver_standings (
    year       int           NOT NULL,
    round      int           NOT NULL,
    driverref  text          NOT NULL,   -- API driverId, e.g. max_verstappen
    points     numeric(5,1)  NOT NULL,
    position   int,
    wins       int           NOT NULL,
    PRIMARY KEY (year, round, driverref)
);

CREATE TABLE IF NOT EXISTS silver.api_constructor_standings (
    year            int           NOT NULL,
    round           int           NOT NULL,
    constructorref  text          NOT NULL,   -- API constructorId, e.g. red_bull
    points          numeric(5,1)  NOT NULL,
    position        int,
    wins            int           NOT NULL,
    PRIMARY KEY (year, round, constructorref)
);

CREATE TABLE IF NOT EXISTS silver.api_laps (
    year                   int  NOT NULL,
    round                  int  NOT NULL,
    driverref              text NOT NULL,
    lap                    int  NOT NULL,
    position_laptimes      int,
    milliseconds_laptimes  int,
    PRIMARY KEY (year, round, driverref, lap)
);

CREATE TABLE IF NOT EXISTS silver.api_pitstops (
    year                   int  NOT NULL,
    round                  int  NOT NULL,
    driverref              text NOT NULL,
    stop                   int  NOT NULL,
    lap_pitstops           int,
    milliseconds_pitstops  int,
    PRIMARY KEY (year, round, driverref, stop)
);

CREATE TABLE IF NOT EXISTS silver.api_results (
    year                      int           NOT NULL,
    round                     int           NOT NULL,
    -- Race
    name_x                    text,          -- race name
    date                      date,
    race_start_utc            timestamptz,
    -- Circuit
    circuitref                text,
    name_y                    text,          -- circuit name
    location                  text,
    country                   text,
    lat                       numeric(9,6),
    lng                       numeric(9,6),
    -- Driver
    driverref                 text          NOT NULL,
    code                      text,
    forename                  text,
    surname                   text,
    dob                       date,
    nationality               text,
    -- Constructor
    constructorref            text,
    name                      text,
    nationality_constructors  text,
    -- Result
    positiontext              text,
    position                  int,           -- NULL for unclassified drivers
    positionorder             int,
    points                    numeric(4,1),
    grid                      int,
    laps                      int,
    milliseconds              int,
    fastestlap                int,
    rank                      int,
    fastestlaptime_ms         int,
    fastestlapspeed           numeric(6,3),
    status                    text,
    PRIMARY KEY (year, round, driverref)
);

CREATE TABLE IF NOT EXISTS silver.api_races (
    year         int  NOT NULL,
    round        int  NOT NULL,
    fp1_date     date,
    fp2_date     date,           -- NULL on sprint weekends
    fp3_date     date,           -- NULL on sprint weekends
    quali_date   date,
    sprint_date  date,           -- only on sprint weekends
    PRIMARY KEY (year, round)
);

-- Weather silver: one row per race and hour (the 24 hours of the race day, UTC), from
-- bronze.api_weather. Which hours belong to the race is decided in gold.
CREATE TABLE IF NOT EXISTS silver.weather (
    year              int           NOT NULL,
    round             int           NOT NULL,
    hour_utc          timestamptz   NOT NULL,   -- the hour the values belong to
    temperature_c     numeric(4,1),             -- instant value at hour_utc
    humidity_pct      int,                      -- instant value at hour_utc
    precipitation_mm  numeric(5,1),             -- sum of the preceding hour
    rain_mm           numeric(5,1),             -- liquid part of precipitation_mm
    wind_speed_kmh    numeric(5,1),             -- instant value at hour_utc
    wind_gust_kmh     numeric(5,1),             -- maximum of the preceding hour
    PRIMARY KEY (year, round, hour_utc)
);