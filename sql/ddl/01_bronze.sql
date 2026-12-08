-- Bronze layer: raw data as it arrived, nothing is cleaned.
-- 1. bronze.csv_f1: raw copy of the source CSV, one table, same column order as the file.
--    Rules: all source columns are text, nothing is cleaned or renamed (except lower-casing),
--    no primary key on business columns (the flattened source repeats every result ~115 times).
--    Technical columns at the end are filled by the loader, not taken from the CSV.
-- 2. bronze.api_*: raw messages from the API topics, one table per topic (see the end of this file).

CREATE TABLE IF NOT EXISTS bronze.csv_f1 (
    csv_index                          text,  -- first CSV column, unnamed in the file

    -- Result
    resultid                           text,
    raceid                             text,
    driverid                           text,
    constructorid                      text,
    number                             text,
    grid                               text,
    position                           text,
    positiontext                       text,
    positionorder                      text,
    points                             text,
    laps                               text,
    time                               text,
    milliseconds                       text,
    fastestlap                         text,
    rank                               text,
    fastestlaptime                     text,
    fastestlapspeed                    text,
    statusid                           text,

    -- Race
    year                               text,
    round                              text,
    circuitid                          text,
    name_x                             text,
    date                               text,
    time_races                         text,
    url_x                              text,
    fp1_date                           text,
    fp1_time                           text,
    fp2_date                           text,
    fp2_time                           text,
    fp3_date                           text,
    fp3_time                           text,
    quali_date                         text,
    quali_time                         text,
    sprint_date                        text,
    sprint_time                        text,

    -- Circuit
    circuitref                         text,
    name_y                             text,
    location                           text,
    country                            text,
    lat                                text,
    lng                                text,
    alt                                text,
    url_y                              text,

    -- Driver
    driverref                          text,
    number_drivers                     text,
    code                               text,
    forename                           text,
    surname                            text,
    dob                                text,
    nationality                        text,
    url                                text,

    -- Constructor
    constructorref                     text,
    name                               text,
    nationality_constructors           text,
    url_constructors                   text,

    -- Lap
    lap                                text,
    position_laptimes                  text,
    time_laptimes                      text,
    milliseconds_laptimes              text,

    -- Pit stop
    stop                               text,
    lap_pitstops                       text,
    time_pitstops                      text,
    duration                           text,
    milliseconds_pitstops              text,

    -- Driver standings
    driverstandingsid                  text,
    points_driverstandings             text,
    position_driverstandings           text,
    positiontext_driverstandings       text,
    wins                               text,

    -- Constructor standings
    constructorstandingsid             text,
    points_constructorstandings        text,
    position_constructorstandings      text,
    positiontext_constructorstandings  text,
    wins_constructorstandings          text,

    status                             text,

    -- Technical (metadata) columns
    ingested_at      timestamptz NOT NULL DEFAULT now(),  -- when the row arrived in the database
    source_file      text                                -- name of the CSV the row came from

);


-- API bronze: one table per Kafka topic. One row is one message, i.e. one page of an API
-- answer, stored as it came in `payload`. The key is the race (or season) plus page_offset,
-- the position of the page's first record in the whole answer (MRData.offset: 0, 100, ...).
-- The loader uses an upsert, so reading the same message again replaces the row.

-- Per-race topics: key (season, round, page_offset)
CREATE TABLE IF NOT EXISTS bronze.api_laps (
    season       integer      NOT NULL,
    round        integer      NOT NULL,
    page_offset  integer      NOT NULL,
    payload      jsonb        NOT NULL,
    ingested_at  timestamptz  NOT NULL DEFAULT now(),  -- when the page arrived in the database
    PRIMARY KEY (season, round, page_offset)
);

CREATE TABLE IF NOT EXISTS bronze.api_pitstops (
    season       integer      NOT NULL,
    round        integer      NOT NULL,
    page_offset  integer      NOT NULL,
    payload      jsonb        NOT NULL,
    ingested_at  timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (season, round, page_offset)
);

CREATE TABLE IF NOT EXISTS bronze.api_results (
    season       integer      NOT NULL,
    round        integer      NOT NULL,
    page_offset  integer      NOT NULL,
    payload      jsonb        NOT NULL,
    ingested_at  timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (season, round, page_offset)
);

CREATE TABLE IF NOT EXISTS bronze.api_driver_standings (
    season       integer      NOT NULL,
    round        integer      NOT NULL,
    page_offset  integer      NOT NULL,
    payload      jsonb        NOT NULL,
    ingested_at  timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (season, round, page_offset)
);

CREATE TABLE IF NOT EXISTS bronze.api_constructor_standings (
    season       integer      NOT NULL,
    round        integer      NOT NULL,
    page_offset  integer      NOT NULL,
    payload      jsonb        NOT NULL,
    ingested_at  timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (season, round, page_offset)
);

-- Per-season topic (the race calendar with session dates): no round, key (season, page_offset)
CREATE TABLE IF NOT EXISTS bronze.api_races (
    season       integer      NOT NULL,
    page_offset  integer      NOT NULL,
    payload      jsonb        NOT NULL,
    ingested_at  timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (season, page_offset)
);

-- Weather bronze: not a Kafka topic, the weather task writes it directly.
-- One row is one race: the whole Open-Meteo answer for the race day (24 hourly values),
-- stored as it came in `payload`. The key is (season, round); the upsert replaces the row
-- when the same race is loaded again.
CREATE TABLE IF NOT EXISTS bronze.api_weather (
    season       integer      NOT NULL,
    round        integer      NOT NULL,
    payload      jsonb        NOT NULL,
    ingested_at  timestamptz  NOT NULL DEFAULT now(),  -- when the answer arrived in the database
    PRIMARY KEY (season, round)
);