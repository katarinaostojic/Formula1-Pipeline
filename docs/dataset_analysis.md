# F1 dataset: analysis, data irregularities and model draft

This document records what we learned about the source dataset, which irregularities have to be fixed in code, and which data model we use. Where something was not verified, it is stated next to the claim.

## 1. Goal and context

The task is to build a data pipeline for Formula 1 data: a data model (fact constellation with snowflake elements), ETL in Airflow with Kafka, ingestion of additional data from an API, and a Power BI report. This document covers the first step: dataset analysis and the data model.

The source `formula1DataEngineeringDataset.csv` covers the seasons 2012 to 2023.

## 2. Environment

Development runs on Windows. Docker Engine is installed in Ubuntu on WSL 2 (no Docker Desktop). The containers are started through `docker-compose.yml`:

| Service | Image | Note |
| --- | --- | --- |
| warehouse-db | `postgres:16` | warehouse database `f1_dw`, on port 5433 |
| airflow-db | `postgres:16` | Airflow internal database |
| airflow (apiserver, scheduler, dag-processor, triggerer) | `apache/airflow:3.1.5` | UI on port 8080 |
| kafka | `apache/kafka:3.9.1` | external listener on port 29092 |
| pgAdmin | installed on Windows | connects to `localhost:5433` |

Credentials and secrets are not stored in `docker-compose.yml`. They live in a local `.env` file (not in git); `.env_example` lists the variable names without values.

## 3. Dataset in numbers

The CSV is one flattened table: 518,417 rows and 76 columns (75 named columns plus an unnamed index), created by joining about 10 original F1 tables. There are only 4,502 actual results, so each result is repeated about 115 times on average (because of the join with laps and pit stops). The first column of the file has no name; it is a pandas index from an earlier export and is not used.

| Entity | Count in file | Key |
| --- | --- | --- |
| Seasons | 12 (2012–2023) | `year` |
| Races | 232 | `raceId` |
| Circuits | 34 | `circuitId` |
| Constructors | 20 | `constructorId` |
| Drivers | 65 | `driverId` |
| Statuses | 65 | `statusId` |
| Results (driver in a race) | 4,502 | `resultId`, equivalent to (`raceId`, `driverId`) |
| Laps (without duplicates) | 256,836 | (`raceId`, `driverId`, `lap`) |
| Pit stops (without duplicates) | 8,975 | (`raceId`, `driverId`, `stop`) |
| Driver standings | 4,502 | `driverStandingsId` |
| Constructor standings | 2,398 | `constructorStandingsId` |

Consistency checks:

- All 23 checks that one dimension key always has the same attributes (e.g. `driverId` → name, date of birth, nationality; `raceId` → year, date, circuit) found 0 deviations. Dimensions can therefore be safely extracted from the CSV.
- For a given `resultId` the points are always the same, so deduplication by `resultId` is safe. Only points were checked, not all columns.
- The columns `driverRef`, `constructorRef` and `circuitRef` are unique (65, 20, 34) and readable, so they work as a shared key with the API.

Note on counts of empty values in this document: they were counted in the flattened table (518,417 rows), not at result level, so they are larger than the actual number of empty results.

## 4. Columns by group

The suffixes `_x`, `_y`, `_laptimes`, `_pitstops`, `_driverstandings` and `_constructorstandings` appeared because column names collided during the join.

| Group | Columns | Meaning |
| --- | --- | --- |
| Result | `resultId`, `grid`, `position`, `positionText`, `positionOrder`, `points`, `laps`, `time`, `milliseconds`, `fastestLap`, `rank`, `fastestLapTime`, `fastestLapSpeed`, `statusId`, `status`, `number` | how the driver did in the race |
| Race | `raceId`, `year`, `round`, `name_x`, `date`, `time_races`, `fp1/fp2/fp3/quali/sprint` (`_date` and `_time`), `url_x` | which race and when |
| Circuit | `circuitId`, `circuitRef`, `name_y`, `location`, `country`, `lat`, `lng`, `alt`, `url_y` | where it is driven |
| Driver | `driverId`, `driverRef`, `number_drivers`, `code`, `forename`, `surname`, `dob`, `nationality`, `url` | who drove |
| Constructor | `constructorId`, `constructorRef`, `name`, `nationality_constructors`, `url_constructors` | who they drive for |
| Lap | `lap`, `position_laptimes`, `time_laptimes`, `milliseconds_laptimes` | every lap of every driver |
| Pit stop | `stop`, `lap_pitstops`, `time_pitstops`, `duration`, `milliseconds_pitstops` | every pit entry |
| Driver standings | `driverStandingsId`, `points_driverstandings`, `position_driverstandings`, `positionText_driverstandings`, `wins` | championship state after the race |
| Constructor standings | `constructorStandingsId`, `points_constructorstandings`, `position_constructorstandings`, `positionText_constructorstandings`, `wins_constructorstandings` | constructors' championship state after the race |

## 5. Formula 1 concepts

This part is general F1 knowledge, except where marked as verified.

| Concept | Meaning | Where it appears in the data |
| --- | --- | --- |
| Season | one championship per year | `year` |
| Race (Grand Prix) | one race in a season | `raceId`, `name_x` |
| Round | sequence number of the race in the season | `round` |
| Circuit | the place where the race is driven; the same circuit is used over several years | `circuitId` |
| Constructor | the team that builds the car and fields two drivers | `constructorId` |
| FP1, FP2, FP3 | free practice sessions, no points | `fp1_date`... |
| Qualifying | determines the starting position | `quali_date` |
| Sprint | a short race on some weekends, since 2021 | `sprint_date` |
| Grid | starting position; pole is first place; 0 means a pit-lane start (verified, see section 8) | `grid` |
| `position` / `positionOrder` | final position; `position` is empty for unclassified drivers, `positionOrder` always exists | |
| `positionText` | numbers or letters: R retired, D disqualified, E excluded, N not classified | |
| Points | points for the final position: 25, 18, 15... down to tenth place | `points` |
| Status | how the driver finished: Finished, +1 Lap or the reason for retirement | `status` |
| DNF | Did Not Finish | |
| Fastest lap | the driver's best lap in the race; `rank` 1 is the fastest in the race | `fastestLap`, `rank` |
| Pit stop | entering the pit lane, usually to change tyres, takes about 20 to 25 s | `stop`, `duration` |
| Red flag | race interruption; cars wait in the pit lane | very long pit stops |
| Standings | championship order of drivers and constructors, updated after each race | `*_driverstandings`, `*_constructorstandings` |

There are 65 statuses. Proposed grouping (ours, not in the data) for `status_group`:

| Group | Examples |
| --- | --- |
| Finished | Finished |
| Lapped | +1 Lap, +2 Laps ... +11 Laps (8 values) |
| Collision and damage | Accident, Collision, Collision damage, Spun off, Damage |
| Engine, fuel, cooling | Engine, Power Unit, Turbo, ERS, Overheating, Radiator, Oil leak, Fuel pump... |
| Gearbox and drivetrain | Gearbox, Transmission, Clutch, Differential, Driveshaft, Drivetrain |
| Chassis, brakes, aerodynamics | Brakes, Suspension, Steering, Hydraulics, Front wing, Rear wing... |
| Tyres and wheels | Tyre, Puncture, Wheel, Wheel nut |
| Electrical | Electrical, Electronics, Alternator, Battery |
| Other | Mechanical, Technical, Retired (also the group of any status that is not in the mapping) |
| Administrative | Disqualified, Excluded, Withdrew, Illness |

The statuses `+N Lap(s)` are matched by a rule (text such as `+1 Lap` or `+11 Laps`), not listed one by one. The mapping of the other statuses is in `config/config.py` (`STATUS_GROUPS`). A status that is not in the mapping is loaded into the group `Other` and the load logs a warning with its name, so a new status never stops the pipeline and never lands in a wrong group.

## 6. Data irregularities

The idea is that cleaning (types, empty values, unused columns) is done in the silver layer, and entity-level handling (deduplication by entity, splitting into tables) in the gold layer.

### Duplicates

No row is duplicated: every row is unique by (`raceId`, `driverId`, `lap`, `stop`) (checked: 0 fully identical rows and 0 duplicates by this key). The repetition comes from the join, where the same result, lap or pit stop appears in many rows. The actions below are therefore applied when the entities are split into tables in gold.

| What | Evidence | Action |
| --- | --- | --- |
| Every result repeated about 115 times | 518,417 rows vs 4,502 `resultId` | deduplicate by `resultId` |
| Same lap repeated | repeated for every pit stop | deduplicate by (`raceId`, `driverId`, `lap`) |
| Same pit stop repeated | repeated for every lap | deduplicate by (`raceId`, `driverId`, `stop`) |
| Driver, constructor and circuit description repeated in every row | the same driver thousands of times | extract into dimensions |

### Empty values

| Column | Problem | Action |
| --- | --- | --- |
| all | empty is written as the text `\N` | bronze keeps it as text, silver converts `\N` to NULL |
| `sprint_date`, `sprint_time` | a sprint exists only on 9 weekends | NULL is correct |
| `fp1/fp2/fp3/quali` dates | empty in the CSV for everything before 2021 (earliest `fp1_date` is 2021-03-26) | filled in `silver.csv_f1` from the API after every CSV silver load (section 12); stays NULL where the API has no such session |
| `fp1/fp2/fp3/quali/sprint` times | exist only for 2022 (22 races) and 2023 (12 races); for 2021 only dates exist | not carried over, only dates are kept |
| `time`, `milliseconds` | the time exists only for drivers who finished on the winner's lap | NULL; use `milliseconds` |
| `position` | empty for DNF and unclassified drivers | NULL; sort by `positionOrder` |
| `rank` | value 0 means the driver has no fastest lap; all 14 cases coincide with an empty `fastestLap` | convert `rank = 0` to NULL, so that 0 is not mistaken for the fastest lap, with rank 1 then reading as second fastest |
| `fastestLap`, `fastestLapTime`, `fastestLapSpeed` | empty together when there is no fastest lap | NULL, not 0; the back-fill (section 12) fills them from the API only where the API has a fastest lap |
| `alt` | altitude is missing for some circuits | NULL |
| `number_drivers` | many empty, and `number` exists as well | drop |

### Formats and types

| Column | Format | Action |
| --- | --- | --- |
| `date`, `dob` | text `2012-03-18` | DATE |
| `time_races` | text `06:00:00`, UTC (checked against the API) | combine with `date` into `race_start_utc` in silver |
| `time` | mixed: winner `1:34:09.565`, others `+4.075` or `+1:19.719` | do not carry over, keep only `milliseconds` |
| `time_laptimes`, `duration`, `fastestLapTime` | text `1:29.187` or `23.275` | do not carry over; convert `fastestLapTime` to milliseconds (`fastest_lap_time_ms`) |
| `time_pitstops` | time of day when the stop started (`17:28:30`), not a duration | do not carry over; the duration is `milliseconds_pitstops` |
| `position`, `fastestLap` | float type because of empty values | integer type that allows NULL |
| `positionText` | mixed numbers and letters | keep as text |
| `url_*` | links to Wikipedia | drop |
| `positionText_driverstandings`, `positionText_constructorstandings` | same as `position_*` | drop |

Converting the fastest lap time to milliseconds, e.g. `1:29.187` = 89,187 ms.

### Inconsistencies and exceptions

- The driver `code` is not unique: `VER` (Verstappen and Vergne), `MSC` (both Schumachers), `HAR` (Hartley and Haryanto). The key is `driverId`.
- A team is renamed, and each name gets its own `constructorId`: Force India, Racing Point, Aston Martin; Toro Rosso and AlphaTauri; Renault and Alpine; Lotus F1; Marussia and Manor. Team continuity is not visible by itself (domain knowledge, not from the file).
- Chinese Grand Prix 2014: for all 20 drivers in the results, `laps` is 2 lower than the last lap in the laps table (54 vs 56 for the lead-lap finishers, 53 vs 55 and 52 vs 54 for the lapped ones). `laps` in the source is probably wrong for this race. In total 28 of 4,502 results have a `max(lap)` different from `laps`; the other 8 differ by 1 to 2 laps (Hungarian GP 2014: 5 drivers, Indian GP 2012: 2, Canadian GP 2012: 1).
- Extreme values: the five longest pit stops are from the 2022 British Grand Prix, about 51 minutes (3,063,000 to 3,069,000 ms). This is almost certainly a red-flag stoppage, not a real pit stop. The longest lap is 3,803,459 ms (about 63 minutes): Chilton, lap 2 of the 2014 British Grand Prix. Do not delete; flag with the `is_red_flag` column. The source has no data about race interruptions, so the flag is derived from the pit stop durations (see the next point).
- Rule for `is_red_flag`: a pit stop is flagged if it lasts 5 minutes or more **and** at least 10 different drivers have such a long stop in the same race (a red flag stops the whole field, so many drivers are affected at once). The values are in `config/config.py` (`RED_FLAG_PIT_STOP_MS`, `RED_FLAG_MIN_DRIVERS`). They come from the data: the median pit stop is about 24 s, the 99th percentile is about 26 minutes, and no stop lasts between 162,042 ms (about 2.7 minutes) and 387,399 ms (about 6.5 minutes), so any threshold in that gap gives the same result. 373 stops in 17 races are flagged; in these races between 13 and 22 different drivers have such a stop (the smallest number is in the Tuscan GP 2020). The exception is the Italian GP 2016: one driver has a stop of about 13.5 minutes (810,454 ms) and no other driver in that race has a long stop, so it is not flagged (the cause is unknown). The flag is a derived estimate, not a fact from the source: a red flag with fewer than 10 drivers on track would not be flagged, and the rule should be checked again when API data is added.
- `time_races` is UTC: checked against the Jolpica-F1 API, which returns the time with a `Z` suffix (e.g. Australia 2012: `06:00:00Z`, in the file `06:00:00`).

## 7. What is missing from the dataset

The file is not complete: entire races and some drivers are missing. Verified by comparison with the Jolpica-F1 API (`api.jolpi.ca/ergast/f1`).

| Race | Results in file | Results in API | Missing |
| --- | --- | --- | --- |
| 2012, round 1 | 19 | 22 | 3 |
| 2015, round 1 | 13 | 18 | 5 |
| 2017, round 1 | 16 | 20 | 4 |
| 2021, round 12 (Belgian) | 0 | 20 | whole race |
| 2023, round 13 (Dutch) | 0 | 20 | whole race |

- **Whole races:** the file has 232 races, while the 2012–2023 calendar has 243 (20, 19, 19, 19, 21, 20, 21, 21, 17, 22, 22, 22; source: Wikipedia, list of seasons). The Belgian GP 2021 (round 12) is missing, and the 2023 season stops at round 12 (Belgian), so 10 races are missing.
- **Individual drivers:** after 2015 the average is about 18 to 19 results per race, while there were 20 to 22 cars.
- **Assumption (mostly confirmed):** the columns `lap` and `stop` have no empty values, so the join probably kept only drivers who have at least one lap and one pit stop. For 5 races we compared the missing drivers with the API: all 18 retired or did not start; 12 of them completed 0 or 1 laps (statuses such as Collision, Accident, Power loss, Withdrew), and 6 retired after 10 to 25 laps (gearbox, power unit, hydraulics, brakes, water leak, turbo). We did not compare the pit stops of these drivers, so it is not proven that they had no stop.
- **Consequence:** retirements (DNF) are underrepresented in the data, especially those in the first lap. Points are not affected, because the missing drivers did not score.

The API can fill empty values of rows that already exist (section 12). Missing rows are a different case: a whole race, such as the Belgian GP 2021, is loaded from the API as a new race, and a driver that has no row in the CSV (for example Alonso and Hartley in 2018 round 14, which the API has) is a new row, not an empty value, so the back-fill does not add it. Whether such drivers are added is an open question for the team.

## 8. Checks of domain facts

| Question | Finding | Status |
| --- | --- | --- |
| Number of races 2012–2023 | 243 according to Wikipedia | confirmed |
| Points 50, 36, 30 | The final race of 2014 in Abu Dhabi had double points for the first time in history: winner Hamilton 50, second Massa 36, third Bottas 30 ([F1 live timing](https://core-ecs-origin-livetiming.core-dns.watchliveformula1.com/en/latest/article/race-brilliant-hamilton-claims-world-title-with-abu-dhabi-victory.4jEFIUu6r09AcrYuPuqXg1)) | confirmed for 50, 36, 30; other double values (24, 20) were not checked |
| Points 26 (and 11, 13, 16, 19) | From 2019 to 2024 there was a bonus point for the fastest lap for drivers in the top ten, so a winner can get 26 ([The Race](https://www.the-race.com/formula-1/f1s-right-to-drop-its-ridiculous-fastest-lap-rule/)) | confirmed |
| `grid = 0` | Pit-lane start ([Formula1.com](https://www.formula1.com/en/latest/article/explained-pit-lane-starts-why-drivers-start-from-the-back.6GUzecVqR4rbSwNT79OGG3)); in the data: Kubica, Belgium 2019, `grid = 0`, finished 17th | confirmed |

## 9. Data model

Everything in the CSV is either a description (dimension) or an event with a number (fact table). Grain is the size of one row of a fact table.

The model is a star schema with several fact tables that share dimensions (fact constellation). The dimensions `dim_race` and `dim_driver` are partially normalized (snowflake) towards `dim_circuit` and `dim_date`, so the model is not a pure star.

The data flow is a medallion architecture in the same Postgres database (schemas `bronze`, `silver`, `gold`):

1. **Bronze:** raw CSV and API data, all columns as text, nothing is changed. Technical columns are added (load time, source file, Kafka topic, partition and offset). The CSV is loaded as it is, with no column selection and no check of its columns. It is first written to a staging table (`bronze.csv_f1_staging`, created by Spark from the columns of the CSV, all text); only if the staging table is not empty and has as many rows as the CSV, it replaces `bronze.csv_f1` in one transaction (`DROP TABLE` and `RENAME`). A failed load therefore never leaves bronze empty or half-loaded, and bronze always matches the file exactly, also when the CSV gets a new column. The loader adds two technical columns, `source_file` and `ingested_at`.
2. **Silver:** mechanical clean version of bronze: one flat table with the same grain as the CSV (one row is a result, a lap and a pit stop). It has proper types, `\N` as NULL, `rank = 0` as NULL, `date` and `time_races` combined into `race_start_utc` and unused columns dropped. It has a primary key (`raceid`, `driverid`, `lap`, `stop`), the minimal set of ids that identifies a row, and no relations. It is loaded with an upsert through a temporary staging table (`silver.csv_f1_staging`, created before each load and dropped afterwards): new rows are inserted and rows with an existing key are updated.
3. **Gold:** the business layer. The data is split into dimensions and fact tables, deduplicated by entity, relations and keys are created and domain rules are applied. This is the star schema used by Power BI. The gold tables are created by `sql/ddl/03_gold.sql` and are never dropped or truncated. Spark builds each table from silver and writes it to a temporary staging table in the `gold` schema (`gold.<table>_staging`), and an SQL upsert moves it to the real table: the first load inserts all rows, later loads update existing rows and add new ones. The columns, types and primary key of every gold table are also written in `GOLD_TABLES` in `config/config.py`; the load checks that this matches the real table in Postgres, and the primary keys used by the upsert are taken from it.

Kafka transfers the CSV rows into bronze, and Airflow runs each transition as a separate task. API data enters bronze (Kafka consumer, one table per endpoint). In silver it is cleaned into separate tables (`silver.api_*`) that hold only races that are not in the CSV, and gold is built from both silvers (section 12). Weather data does not use Kafka: a task calls Open-Meteo and writes the answers directly to bronze (section 13).

The whole flow is one DAG, `f1_pipeline`, with task groups: `create_schemas`, `csv` (bronze, silver), `api` (bronze, silver, back-fill, done), `gold` and `weather` (bronze, silver, gold). The API part is optional: `api.done` runs even if an API task fails, so a failing API does not stop the CSV data from reaching gold. Gold waits for `csv.silver` and `api.done`, and loads the dimensions first and the fact tables after them (the fact tables have foreign keys to the dimensions). The `weather` group runs after `gold`, because it reads the circuit coordinates and the race start from the gold dimensions (section 13).

Every load starts with a check task where there is one (`check_csv`, `check_silver`, `check_api_silver`, `check_gold`, `check_weather_silver`; code in `plugins/f1_pipeline/checks.py`, `plugins/f1_api/checks.py` and `plugins/f1_weather/checks.py`), so the load task only writes data. If a check or a load fails, the tasks after it in the same flow do not run; only the tasks of the optional API flow that are set to run after failures (`all_done`) still run.

### Dimensions

| Dimension | Description | Key | Main columns |
| --- | --- | --- | --- |
| `dim_driver` | who drove | `driver_id` | `driver_ref`, `code`, `forename`, `surname`, `dob` (FK to `dim_date`), `nationality` |
| `dim_constructor` | team | `constructor_id` | `constructor_ref`, `name`, `nationality` |
| `dim_circuit` | circuit | `circuit_id` | `circuit_ref`, `circuit_name`, `location`, `country`, `lat`, `lng`, `alt` |
| `dim_race` | race, linked to the circuit and date | `race_id` | `circuit_id` (FK), `race_date` (FK), `year`, `round`, `race_name`, `race_start_utc`, session dates (filled from the API for 2012–2020) |
| `dim_date` | calendar from 1969-01-01 to 31 December of the latest year in the data | `full_date` | year, month, day, quarter, day of week |
| `dim_status` | finishing status | `status_id` | `status`, `status_group` (our proposal) |

`dim_date` starts in 1969 because the earliest driver date of birth in the data is 1969-01-03 (Michael Schumacher). The end is not fixed in the config: it is 31 December of the year of the latest date in the data (including dates of birth), so new API races extend the calendar. With the CSV data only, the calendar has 20,088 rows (until 2023-12-31).

### Fact tables

| Fact table | One row is | Rows | Measures |
| --- | --- | --- | --- |
| `fact_race_result` | a driver in one race | 4,502 | `grid`, `position`, `position_text`, `position_order`, `points`, `laps`, `milliseconds`, `fastest_lap`, `rank`, `fastest_lap_time_ms`, `fastest_lap_speed` |
| `fact_lap_time` | one lap of one driver | 256,836 | `position`, `milliseconds` |
| `fact_pit_stop` | one pit stop of one driver | 8,975 | `lap`, `duration_ms`, `is_red_flag` |
| `fact_driver_standings` | driver standings after a race | 4,502 | `points`, `position`, `wins` |
| `fact_constructor_standings` | constructor standings after a race | 2,398 | `points`, `position`, `wins` |
| `fact_race_weather` | the weather during one race | 312 | `hours`, `avg_temperature_c`, `avg_humidity_pct`, `total_precipitation_mm`, `avg_wind_speed_kmh`, `max_wind_gust_kmh`, `is_rain` |

Why six fact tables: each kind of event has a different grain. If points were in the same table as laps, the sum of points in Power BI would be multiplied by the number of laps. Driver and constructor standings are kept from the source rather than computed from results, because the dataset has missing data and because standings include rules such as double points.

Columns that are not in the CSV and that we add: `fastest_lap_time_ms` (computed from text), `race_start_utc` (combined from `date` and `time_races`), `is_red_flag` (derived flag for a probable race interruption, see section 6) and `status_group` (status grouping). `fact_race_weather` has no source in the CSV: it is built from the Open-Meteo data (section 13).

The DBML model is in the file `docs/f1_model.dbml` (opens in dbdiagram.io).

## 10. Cleaning and transformation rules

### Silver (bronze to silver)

1. Before the load, the task `check_silver` checks the schema of the incoming bronze table against `config/config.py` (`SILVER_COLUMNS` and `SILVER_DERIVED_COLUMNS`): a missing column or a column that is not text stops the DAG, an extra column only logs a warning and is ignored.
2. The same task checks that the silver table has every column of `SILVER_COLUMNS` (column names are read from the database, `information_schema.columns`): a column that the code writes but the table does not have stops the DAG, a column that the table has but the code does not write is only logged as a warning. Only names are compared, because Spark and Postgres name some types differently.
3. Convert `\N` to NULL (bronze keeps all values as text).
4. Convert types: dates to DATE, `time_races` to TIME, `position`, `fastestLap` and other whole numbers to integer types that allow NULL, points and speeds to numeric.
5. Convert `rank = 0` to NULL.
6. Convert `fastestLapTime` (for example `1:29.187`) to milliseconds (`fastestlaptime_ms`).
7. Combine `date` and `time_races` (UTC) into `race_start_utc` (`timestamptz`); the time zone of the silver Spark session is fixed to UTC.
8. Drop columns: the unnamed index, `url*`, `number`, `number_drivers`, `time`, `time_laptimes`, `time_pitstops`, `duration`, the session time columns (`fp1_time`, `fp2_time`, `fp3_time`, `quali_time`, `sprint_time`), `positionText_driverstandings`, `positionText_constructorstandings` and the text version of the fastest lap time.
9. Write the cleaned data to a temporary staging table (created before each load and dropped afterwards) and upsert it into silver by the primary key (`raceid`, `driverid`, `lap`, `stop`): insert new rows, update rows whose key already exists. If the staging table is empty or has a different number of rows than bronze, the load stops before the upsert.

### Gold (silver to gold)

1. Before the load, the task `check_gold` checks that every gold table in Postgres matches `GOLD_TABLES` in `config/config.py` (column names, types as Postgres prints them, and the primary key); all differences are reported together and stop the DAG.
2. The same task checks the schema of the silver table against `SILVER_COLUMNS` (names and Spark types, `SILVER_READ_TYPE_OVERRIDES` for `time_races`): a missing column or a different type stops the DAG, an extra column only logs a warning and is ignored.
3. Split the flat table into dimensions and fact tables.
4. Deduplicate by entity: results by `resultId`, laps by (`raceId`, `driverId`, `lap`), pit stops by (`raceId`, `driverId`, `stop`), standings by their own IDs.
5. Take `race_start_utc` (`timestamptz`) from silver, where it is built from `date` and `time_races` (UTC).
6. Flag pit stops that probably come from a race interruption with the `is_red_flag` column: 5 minutes or more, in a race where at least 10 different drivers have such a stop (see section 6).
7. Map the statuses to `status_group`: `+N Lap(s)` by a rule, other statuses by the mapping in `config/config.py`, and any status that is not in the mapping to the group `Other` (with a logged warning).
8. Generate `dim_date` from 1969-01-01 to the end of the latest year in the data.
9. Rename columns to the final model names (for example `name_x` to `race_name`).
10. Check that the builder makes exactly the columns of the table in `GOLD_TABLES`: a missing or an extra column stops the load before the rows are counted and before the staging table is created. Only names are compared, because Spark and Postgres name some types differently.
11. Load every table with an upsert: Spark writes the built table to a temporary staging table (`gold.<table>_staging`), the load stops if staging is empty or the number of rows differs from the built DataFrame, one SQL statement (`INSERT ... ON CONFLICT DO UPDATE`) moves the rows into the gold table, and the staging table is dropped even if the load fails.
12. The DAG `load_gold` loads the dimensions first and the fact tables after them (two tasks).

## 11. Project decisions

| Topic | Decision |
| --- | --- |
| Architecture | star schema in the gold layer, medallion (bronze, silver, gold) |
| Silver layer | mechanical clean version of bronze: one flat table with the same grain as the CSV, primary key (`raceid`, `driverid`, `lap`, `stop`), no relations; foreign keys and dimension and fact tables are created only in gold |
| Silver load | upsert by primary key through a temporary staging table: Spark fills staging, one SQL statement moves it to silver, staging is dropped afterwards |
| Source IDs | `resultId`, `driverStandingsId` and `constructorStandingsId` are kept in silver and used for deduplication in gold; they are not stored in gold (natural keys) |
| API data | own silver tables (`silver.api_*`) for races that are not in the CSV; gold is built from both silvers; the CSV stays the source for races it has |
| `dim_circuit` and `dim_date` | separate dimensions linked to `dim_race` (partial snowflake) |
| Driver date of birth | `dim_driver.dob` is linked to `dim_date`, which therefore starts in 1969 |
| Session dates | plain columns in `dim_race`, not linked to `dim_date` |
| Session times | not carried over (they exist only for 2022–2023), only dates are kept |
| Standings | two separate fact tables (drivers and constructors), because they have a different grain |
| Red-flag pit stops | `is_red_flag` column, no deletion |
| Keys | natural keys from the source (`driver_id`, `race_id`...), no surrogate keys |
| `position_text` | in `fact_race_result`, not dropped |
| `number`, `time_pitstops` | not carried over |
| `status_group` | additional column in `dim_status`, not in the source |
| Gaps in the dataset | documented as a known limitation (section 7) |
| Gold load | Spark builds each table, upsert through a temporary staging table in the `gold` schema; gold tables are never dropped or truncated; one merge request for the whole gold layer |
| Gold DAG | `load_gold` with two tasks (dimensions, then fact tables), started by the silver asset |
| `is_red_flag` rule | derived: 5 minutes or more in a race where at least 10 different drivers have such a stop (section 6) |
| Unknown statuses | a status that is not in the mapping goes to the group `Other` and a warning is logged |
| `race_start_utc` | built in silver from `date` and `time_races` (UTC), because it only converts two text columns into one timestamp; gold takes it as it is |
| Bronze load | the CSV is loaded as it is, with no column selection and no check of its columns; it is written to `bronze.csv_f1_staging` first and replaces `bronze.csv_f1` in one transaction only if staging is not empty and has as many rows as the CSV; the loader adds `source_file` and `ingested_at` |
| CSV check | the task `check_csv` before the bronze load: the file exists, is not empty and has a header and at least one data row (plain Python, only the first two rows are read) |
| Check tasks | each DAG has a check task before the load (`check_csv`, `check_silver`, `check_gold`, in `plugins/f1_pipeline/checks.py`), without outlets, so the load task only writes data; builder columns are checked inside the gold load, because they need the built DataFrame |
| Empty staging | if a staging table (bronze, silver or gold) is empty, the load stops before the target table is changed; no Asset is reported, so the next DAG does not start |
| Schema check | `check_schema` (`plugins/f1_shared/schema.py`), run in `check_silver` (bronze column names, all text) and `check_gold` (silver names and types), schema taken from `config/config.py`; a missing column or a different type is an error, an extra column is a warning (silver takes only the columns it needs) |
| Column check against the table (silver) | in `check_silver`, names of the columns are read from the database (`information_schema.columns`) before anything is written: `SILVER_COLUMNS` against the silver table. A column that is written but is not in the table is an error, a column of the table that is not written is a warning. Only names are compared, not types |
| Gold schema in config | `GOLD_TABLES` in `config/config.py` has the columns with Postgres types and the primary key of every gold table (the primary keys for the upsert are taken from it). In `check_gold` every gold table is compared with the real table in Postgres (names, types, primary key), and in the gold load the columns of the builder are compared with it. Every difference is an error, so config, builder and table always match; if `03_gold.sql` changes, `GOLD_TABLES` must change too |
| Weather source | Open-Meteo Historical Weather API (no key, CC BY 4.0, non-commercial); one request per race for the race day in UTC; a separate flow after gold, not through Kafka (section 13) |
| Weather tables | `bronze.api_weather` (one row per race, raw answer), `silver.weather` (one row per race and hour), `gold.fact_race_weather` (one row per race) |
| Hours of a race | the hours of `silver.weather` that overlap the race: from `race_start_utc` to the start plus the time of the winner (red flags included); an hourly row is the hour that ends at `hour_utc` |
| `is_rain` | the total precipitation in the race hours is at least `RAIN_MIN_PRECIPITATION_MM` (0.1 mm) |
| Weather failure | a race that fails is skipped and logged; the task fails only if no race could be loaded; nothing depends on the weather flow |

## 12. Data from the API and back-fill of silver.csv_f1

Source: the Jolpica-F1 API (`api.jolpi.ca/ergast/f1`, the successor of Ergast), licence CC BY-NC-SA 4.0 (non-commercial use). The API is optional: if it is not loaded, the pipeline works with the CSV only.

### Rules agreed with the team

- Only empty values are filled; a value that is already in the CSV is never changed.
- IDs: silver keeps text references (`driverref`, `constructorref`, `circuitref`); gold finds the numeric ID by the reference and gives a new entity the next number (the highest known ID plus 1).
- The CSV is the source for races it has (races are compared by year and round); API silver holds only the other races.

### Status of lapped drivers

The API gives the status `Lapped` and the time of crossing the line, not the race time. In API silver the status is converted to `+N Laps` as in the CSV, where N is the laps of the leader minus the laps of the driver (a driver with the leader's laps keeps the status). Milliseconds of lapped drivers are left empty, because the CSV never records them either.

### Back-fill of `silver.csv_f1`

The task `api.backfill_csv_silver` (`plugins/f1_api/backfill.py`) runs after `csv.silver` and `api.bronze` on every run, because the CSV load rewrites all columns of `silver.csv_f1` and would empty the filled values again. It runs two SQL UPDATEs in one transaction, over data that is already in the database (no staging table, no Spark). Each one fills only empty columns (`COALESCE`), so running it again changes nothing.

| What | Source | Matched by |
| --- | --- | --- |
| Session dates (`fp1_date`, `fp2_date`, `fp3_date`, `quali_date`, `sprint_date`) | `bronze.api_races` | year, round |
| Fastest lap (`fastestlap`, `rank`, `fastestlaptime_ms`, `fastestlapspeed`) | `bronze.api_results` | year, round, driver |

Result: after the back-fill no race of 2012–2023 has an empty `fp1_date`. The fastest lap was checked on the races where it was empty (2014 round 1 and 15, 2015 round 15, 2018 rounds 2, 14 and 18): the empty values belong to single drivers (retired or disqualified) for whom the API has no fastest lap either, so nothing was left to fill with the current data.

### Not filled on purpose

- Milliseconds of lapped drivers in 2023 rounds 1–11: the CSV never records time for lapped drivers, so the table would get data in a form that the rest of it does not have.
- Session dates that a race does not have (for example the sprint of a weekend without a sprint).
- Missing rows (whole races, drivers that have no row at all): they are new rows, not empty values (section 7).

## 13. Weather data from Open-Meteo

Source: the Open-Meteo Historical Weather API (`archive-api.open-meteo.com/v1/archive`), no API key, licence CC BY 4.0, free for non-commercial use (limits: 10,000 calls per day, 5,000 per hour, 600 per minute; one full load needs about 312 calls). Attribution to Open-Meteo is required. The data is reanalysis on a grid of about 10 km, not a measurement at the circuit.

The weather flow is separate from the CSV and API flows. It does not use Kafka: a task calls Open-Meteo and writes the answers directly to bronze (the load is about 312 small requests that are cheap to repeat, so Kafka would add tasks without adding anything we need). It runs after `gold`, because the coordinates of the circuits (`dim_circuit`) and the start of the races (`dim_race`) are needed to ask for the weather, and the time of the winner (`fact_race_result`) is needed to choose the hours of a race.

### Tables

| Layer | Table | One row is | Content |
| --- | --- | --- | --- |
| bronze | `bronze.api_weather` | a race, key (`season`, `round`) | the whole Open-Meteo answer (`payload`, jsonb): 24 hourly values of the race day in UTC, as it came |
| silver | `silver.weather` | a race and an hour, key (`year`, `round`, `hour_utc`) | typed values: `temperature_c`, `humidity_pct`, `precipitation_mm`, `rain_mm`, `wind_speed_kmh`, `wind_gust_kmh` |
| gold | `gold.fact_race_weather` | a race, key `race_id` | the weather during the race: `hours`, `avg_temperature_c`, `avg_humidity_pct`, `total_precipitation_mm`, `avg_wind_speed_kmh`, `max_wind_gust_kmh`, `is_rain` |

The weather table is not part of the API dictionaries in `config/config.py` (`BRONZE_API_TABLES`, `SILVER_API_TABLES`), because those follow the Kafka topics. It has its own constants (`BRONZE_WEATHER_TABLE`, `SILVER_WEATHER_TABLE`, `SILVER_WEATHER_COLUMNS`, `SILVER_WEATHER_KEYS`, `WEATHER_*`). `build_insert_sql` (the upsert of a bronze row) is shared with the API bronze loader (`plugins/f1_shared/common.py`).

### Flow in the DAG

The group `weather` runs after `gold`:

1. `weather.bronze.load_weather_to_bronze` (`plugins/f1_weather/bronze.py`): finds the races that have no row in `bronze.api_weather`, asks Open-Meteo for the weather of the UTC day of `race_start_utc` at the coordinates of the circuit (one request per race, `timezone=UTC`) and upserts the whole answer. A row is saved right after its request, so a task that stops keeps what it has stored, and running it again continues with the races that are still missing. A race that fails after all retries is skipped and logged, and the next run tries it again; the task fails only if it had races to load and none of them worked. The client (`plugins/f1_weather/client.py`) works like the Jolpica client (retries with a growing wait, `Retry-After`), with a pause of 0.2 s between requests, and it rejects an answer without hourly data.
2. `weather.silver.check_weather_silver` and `weather.silver.load_weather_to_silver` (`plugins/f1_weather/checks.py`, `plugins/f1_weather/silver.py`): the check stops the DAG if the bronze table is missing or the silver table does not have the columns that the load writes; the load turns the lists of one answer into one row per hour (Spark `arrays_zip` and `explode`) and upserts them through a staging table, as the other silver loads do. Nothing is chosen here: all 24 hours are kept.
3. `weather.gold.load_fact_race_weather` (`load_gold_weather` in `plugins/f1_pipeline/gold.py`): builds `gold.fact_race_weather`. It is not part of `load_gold_facts`, because `silver.weather` does not exist yet at that point of the DAG; it has its own task after the weather silver.

Nothing depends on the weather flow, so if it fails, the rest of the pipeline is already loaded. The first full load of 312 races takes about 2 minutes for the requests.

### Which hours belong to a race

The race lasts from `race_start_utc` to the start plus the time of the winner (`milliseconds` of the driver in position 1; this time includes red-flag stops, for example 2 h 24 min 4 s at the Dutch GP 2023). Open-Meteo gives precipitation and wind gusts as the sum or maximum of the *preceding* hour, and temperature, humidity and wind speed as the value at the stated time. Every hourly row is therefore treated as the hour that ends at `hour_utc`, and it belongs to the race if

- `hour_utc` is after the start of the race, and
- `hour_utc` minus one hour is before the end of the race.

Example: Dutch GP 2023, start 13:00 UTC, end 15:24 UTC. The rows 14:00, 15:00 and 16:00 are used (`hours = 3`), the row 13:00 (the hour before the start) and 17:00 are not. A race of exactly two hours from 13:00 uses 14:00 and 15:00. For Dutch GP 2023 the result is: average temperature 16.8 °C, average humidity 71.3 %, total precipitation 0.4 mm, average wind speed 26.7 km/h, strongest gust 36.7 km/h, `is_rain = true`.

Aggregation: temperature, humidity and wind speed are averaged over the used hours, precipitation is summed, the gust is the maximum. `is_rain` is true if the total precipitation is at least `RAIN_MIN_PRECIPITATION_MM` (0.1 mm, the precision of the data, so any measured precipitation counts); the value is in `config/config.py`.

### Result of the first load

- 312 rows in `gold.fact_race_weather`, one for every race in `gold.dim_race`; every race has a start time and a winner time.
- Hours used per race: 2 hours in 280 races, 3 in 28, 4 in 3 and 1 in one race (a very short race).
- Rain in 74 of 312 races (about 24 %); average temperatures between 8.1 and 34.6 °C.

### Limitations and open questions

- The values are reanalysis on a grid, so a local shower at the circuit can be missed, and the coordinates are moved to the nearest grid point (a few kilometres from the circuit). The elevation in the answer is the one of the grid point, not of the circuit, and it is not used.
- Temperature, humidity and wind speed are values at the end of each hour, averaged over the used hours; they are not continuous measurements during the race.
- A race without weather or without the time of the winner has no row in the fact table (currently none).
- Altitude: `silver.csv_f1` has `alt` for the CSV circuits, and the 4 circuits that exist only in the API (`circuit_id` 78, 79, 80, 81) have `alt` NULL. The Open-Meteo Elevation API (90 m resolution, attribution to Copernicus required) returned 683, 644, 5 and 12 m for them, but the values are not loaded. Open question for the team.
- To confirm with the team: weather without Kafka, the 0.1 mm limit for `is_rain`, and that the free Open-Meteo API is for non-commercial use only.