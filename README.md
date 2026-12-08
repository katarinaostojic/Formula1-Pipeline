# F1 Data Pipeline

A data engineering project for Formula 1 data (seasons 2012–2023, extended with newer races from an API).
It loads a flattened CSV dataset and two public APIs into a PostgreSQL warehouse using a
**medallion architecture** (bronze → silver → gold). The final layer is a **star schema (fact constellation)**
used by Power BI.

- **Orchestration:** Apache Airflow 3.1.5 (one DAG, `f1_pipeline`)
- **Streaming / ingestion:** Apache Kafka 3.9.1 (API pages travel through Kafka into bronze)
- **Processing:** PySpark 4.3.0 (silver and gold transformations, JDBC to Postgres)
- **Storage:** PostgreSQL 16 (schemas `bronze`, `silver`, `gold`)
- **Sources:** CSV dataset, [Jolpica-F1 API](https://api.jolpi.ca/ergast/f1) (Ergast compatible), [Open-Meteo](https://open-meteo.com/) historical weather

## Architecture

```
                 ┌──────────── CSV flow ────────────┐
 CSV file ──► bronze.csv_f1 ──► silver.csv_f1 ───────────────────────────┐
                                    │   ▲                                │
                                    ▼   │ back-fill                      ▼
 Jolpica API ──► Kafka ──► bronze.api_* ──► silver.api_* ──────────►   GOLD   ──► weather
 (missing races)                                                 (star schema)   bronze ► silver
                                                                      │
 Open-Meteo ◄── reads gold.dim_race / gold.dim_circuit ───────────────┘
```

| Layer | What it holds |
| --- | --- |
| **Bronze** | Raw data as it arrived, all columns as text. One table for the CSV (`bronze.csv_f1`), one table per API topic (one row = one Kafka message / API page, stored as `jsonb`), and `bronze.api_weather`. |
| **Silver** | Mechanically cleaned data: types, `\N` → NULL, derived columns (`race_start_utc`, `fastestlaptime_ms`), unused columns dropped. `silver.csv_f1` keeps the grain of the CSV; `silver.api_*` hold only races that are not in the CSV. |
| **Gold** | Business layer: deduplicated dimensions and fact tables with keys and domain rules, loaded by upsert. |

### DAG `f1_pipeline`

Runs **once a day** (`schedule="@daily"`, midnight UTC) and can also be triggered manually from the Airflow UI.

- `catchup=False`: missed days are not replayed.
- `max_active_runs=1`: runs never overlap (staging tables have fixed names and the Kafka consumer group is shared).
- `retries=2` with a 10 minute delay for every task, so a short network problem with an API does not fail the whole run.

| Task group | Purpose |
| --- | --- |
| `create_schemas` | Runs the DDL files in `sql/ddl/` (idempotent, `CREATE ... IF NOT EXISTS`) and lists created objects. |
| `csv` | `check_csv` → `load_csv_to_bronze` → `check_silver` → `load_bronze_to_silver`. |
| `api` | Finds races the API has but the database does not, produces them to Kafka, consumes into bronze, loads silver, and back-fills missing fields of `silver.csv_f1` (session dates, fastest lap). **Optional:** `api.done` runs even if an API task fails, so gold still builds from CSV data. |
| `gold` | `check_gold` → `load_gold_dimensions` → `load_gold_facts` (dimensions first because of foreign keys). |
| `weather` | Reads circuit coordinates and race start times from gold, loads hourly weather from Open-Meteo into bronze and silver, then builds `gold.fact_race_weather` (after silver, because it needs `silver.weather`). |

Every load is guarded by a check task that validates schemas against `config/config.py`; a mismatch stops the DAG.

## Data model (gold)

Dimensions: `dim_date`, `dim_circuit`, `dim_driver`, `dim_constructor`, `dim_status`, `dim_race`.

| Fact table | One row is |
| --- | --- |
| `fact_race_result` | a driver in one race |
| `fact_lap_time` | one lap of one driver |
| `fact_pit_stop` | one pit stop of one driver (with derived `is_red_flag`) |
| `fact_driver_standings` | driver championship state after a race |
| `fact_constructor_standings` | constructor championship state after a race |
| `fact_race_weather` | aggregated weather during one race (with derived `is_rain`) |

The model is documented in `docs/f1_model.dbml` (open it in [dbdiagram.io](https://dbdiagram.io)) and rendered in `docs/f1_model.png`.

## Project structure

```
.
├── docker-compose.yml        # warehouse-db, airflow-db, Kafka, Airflow services
├── Dockerfile                # Airflow image + Java 17, PySpark, confluent-kafka
├── .env_example              # template for the local .env file
├── config/config.py          # all constants: tables, columns, API/Kafka settings, gold schema, status groups
├── data/                     # source CSV (formula1DataEngineeringDataset.csv)
├── logs/                     # Airflow logs
├── dags/f1_pipeline_dag.py   # the single DAG
├── plugins/
│   ├── f1_shared/            # DB connection, DDL runner, Spark session, staging/upsert helpers, schema checks
│   ├── f1_kafka/             # generic Kafka producer / consumer
│   ├── f1_api/               # Jolpica client, missing-race finder, producer, bronze/silver loaders, back-fill, checks
│   ├── f1_pipeline/          # CSV bronze, silver, gold loaders and checks
│   └── f1_weather/           # Open-Meteo client, bronze/silver loaders, checks
├── sql/ddl/                  # 00_schemas, 01_bronze, 02_silver, 03_gold
├── tests/                    # unit tests (api/, weather/, test_gold.py, fixtures/)
├── powerbi/                  # Power BI report on top of the gold schema
├── exploration/              # one-off pandas scripts used to analyse the source CSV
└── docs/                     # dataset analysis, exploration results, DBML model
```

## Getting started

### Prerequisites

- Docker Engine with the Compose plugin (developed on Ubuntu in WSL 2, no Docker Desktop)
- The source dataset `data/formula1DataEngineeringDataset.csv` (the `data/` folder is mounted into the containers)
- Internet access for the Jolpica-F1 and Open-Meteo APIs

### Setup

1. Create the local environment file and fill in every value:

   ```bash
   cp .env_example .env
   ```

   | Variable | Meaning |
   | --- | --- |
   | `WAREHOUSE_DB_USER`, `WAREHOUSE_DB_PASSWORD`, `WAREHOUSE_DB_NAME` | Warehouse database (star schema) |
   | `WAREHOUSE_DB_HOST`, `WAREHOUSE_DB_PORT` | For scripts run from the host: `localhost` / `5433` |
   | `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD`, `AIRFLOW_DB_NAME` | Airflow metadata database |
   | `AIRFLOW_FERNET_KEY`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET_KEY` | Airflow secrets |
   | `AIRFLOW_UID` | User id inside the container (on Linux: `id -u`) |

   Generate a Fernet key with:
   `python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`

2. Build and start the stack:

   ```bash
   docker compose up -d --build
   ```

3. Open the Airflow UI at <http://localhost:8080> (all users are admins via the simple auth manager), and enable `f1_pipeline`. It then runs every day on its own. Trigger it manually once to load the data right away.

> The first run loads many races from the API and can take a long time: every race is several requests with an 8 s pause between them. Later runs only fetch new races. Let the first run finish before the next scheduled run starts; the runs never overlap, so a scheduled run waits for the running one.

### Ports

| Service | Port |
| --- | --- |
| Airflow UI | `8080` |
| Warehouse Postgres (from host) | `5433` |
| Kafka (from host, `EXTERNAL` listener) | `29092` |

Inside the Docker network, Kafka is reachable as `kafka:9092`. From the host, set `KAFKA_BOOTSTRAP_SERVERS=localhost:29092`.

## Power BI report

The `gold` schema is the only layer the report reads. It is a star schema, so Power BI can use the tables and their relationships as they are, without extra transformations.

### Connecting to the warehouse

1. Make sure the stack is running and the `f1_pipeline` DAG has finished at least once (gold must be filled).
2. In Power BI Desktop: **Get data → PostgreSQL database**.
3. Enter the connection details:

   | Field | Value |
   | --- | --- |
   | Server | `localhost:5433` |
   | Database | the value of `WAREHOUSE_DB_NAME` from `.env` |
   | Data connectivity mode | Import |

4. Use the database credentials from `.env` (`WAREHOUSE_DB_USER` / `WAREHOUSE_DB_PASSWORD`).
5. Select the tables from the `gold` schema (`dim_*` and `fact_*`).

Power BI Desktop runs on Windows while Docker runs in WSL 2. Port `5433` is published by Docker, so `localhost:5433` works from Windows (pgAdmin connects the same way).

### Model

- Relationships follow the foreign keys of the gold tables (for example `fact_race_result.race_id → dim_race.race_id`, `dim_race.circuit_id → dim_circuit.circuit_id`). Dimensions filter facts (one-to-many, single direction).
- Each fact table has its own grain (result, lap, pit stop, standings, weather), so measures should be defined **per fact table**. Do not sum points across a join with laps or pit stops, because that multiplies the values.
- `dim_date` is a full calendar from 1969 to the latest year in the data, so it can be marked as the date table.
- Useful derived columns that are already in gold: `dim_status.status_group`, `fact_pit_stop.is_red_flag`, `fact_race_weather.is_rain`.

All 12 gold tables are loaded into the model (6 dimensions and 6 fact tables). Business logic lives in DAX measures, mostly in `fact_race_result` (for example champion points, standing, wins, podiums, poles, DNF, positions gained) and in `fact_race_weather` (rain races, rain %, hottest / coldest / wettest race).

### Report pages

The report has 8 pages. Every page has a navigator for switching between them.

| Page | Purpose | Main visuals |
| --- | --- | --- |
| **Season** | Overview of one season, selected with a year slicer | Cards (champion driver, champion constructor, points, number of races), drivers' and constructors' standings, points gap between 1st and 2nd through the season, top 5 drivers' points per round, list of races with winners |
| **Season Details** | Season statistics | Wins by driver and by constructor, retirements by status group, fastest lap card, champions by year |
| **Drivers** | Career of a single driver, selected with a driver slicer | Cards (career points, wins, podiums, poles, world titles), points and wins by year, career by year table |
| **Compare Drivers** | Several drivers side by side | Points and wins by year per driver, career totals table, career by year table |
| **Constructors** | Career of a single constructor | Cards (career points, titles, wins, podiums, poles), points and wins by year, career by year table |
| **Compare Constructors** | Several constructors side by side | Points and wins by year per constructor, career totals, career by year table |
| **Weather** | Influence of weather on races (Open-Meteo data) | Cards (average temperature, rain %, rain races, hottest / coldest / wettest race), rain vs dry comparison (DNF, collisions, positions gained, winner's average grid), best drivers by weather, map of circuits by number of rain races, races with weather |
| **Race Detail** | One race in detail | Race info and winner / pole / fastest lap cards, race results table with status, positions by lap, places gained or lost |

### Files

The report is in the `powerbi/` folder (`Formula1.pbix`). Screenshots or a PDF export of the report pages are in `docs/`, so the result can be viewed without Power BI.

### Limitations to keep in mind when reading the report

- Some drivers who retired (especially on the first lap) are missing from the CSV, so retirements are underestimated.
- Milliseconds of lapped drivers are empty in the source.
- The weather is a reanalysis on a grid of about 10 km, not a measurement on the track.
- Rain falls at certain circuits more often (for example Spa and Brazil), so a rain vs dry comparison partly measures the difference between circuits.
- `is_red_flag` is a derived estimate (see Known data issues).
- A start from the pit lane is stored as `grid = 0`; such rows should be excluded from average grid positions.
- Qualifying and free practice results are not in the model (only the session dates), so `grid` is used instead.
- Circuit altitude (`dim_circuit.alt`) is empty for four circuits.

### Refreshing the data

The DAG updates the gold tables every day. To see the new data in the report, use **Refresh** in Power BI Desktop. The report itself is not refreshed automatically.

## Data sources and attribution

- Race results, laps, pit stops and standings: CSV dataset and [Jolpica-F1](https://github.com/jolpica/jolpica-f1) (Ergast compatible), licensed CC BY-NC-SA 4.0. The project is non-commercial.
- Weather data: [Open-Meteo](https://open-meteo.com/) historical weather API, licensed CC BY 4.0 (non-commercial use of the free API).

## Tests

The tests use `unittest`. No real API calls are made (`requests.get` and `time.sleep` are mocked); gold and silver tests run on a local Spark with small hand-made tables for the fake year **2099**, so they never mix with real data. Fixtures are in `tests/fixtures/`.

**Without Docker** (pure Python tests that need only `requests`), from the project root:

```bash
PYTHONPATH=plugins:config python3 -m unittest tests.api.test_api_client tests.api.test_api_processing -v
```

**Inside the Airflow container** (tests that need Spark, psycopg2 or Kafka libraries). `tests/` is not mounted, so each file is piped through stdin:

```bash
docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins:/opt/airflow/config \
  airflow-scheduler python - < tests/test_gold.py
```

Replace `tests/test_gold.py` with any other test file, for example `tests/api/test_api_silver.py` or `tests/weather/test_weather_client.py`. The first Spark test takes a few seconds because Spark has to start.

| Area | Files |
| --- | --- |
| API | `test_api_client`, `test_api_kafka`, `test_api_bronze`, `test_api_silver`, `test_api_processing`, `test_api_backfill`, `test_api_missing_races` |
| Weather | `test_weather_client`, `test_weather_bronze`, `test_weather_silver`, `test_weather_gold`, `test_weather_checks` |
| Gold | `test_gold` |
| Smoke | `test_connection.py` – connects to the warehouse and prints database info (needs the `WAREHOUSE_DB_*` variables) |

## Documentation

- `docs/dataset_analysis.md` – dataset analysis, data irregularities, cleaning rules and the data model
- `docs/exploration_results.md` – concrete example outputs of the exploration scripts
- `docs/f1_model.dbml` / `docs/f1_model.png` – the star schema
- `powerbi/` – the Power BI report (see the section above)
- `exploration/` – scripts `01`–`08` that profile the CSV and compare it with the API (they read `data/formula1DataEngineeringDataset.csv`; their raw output goes to `exploration/output/`, which is not committed)

## Known data issues (handled in code)

- The CSV is one flattened table (518,417 rows, ~115 copies of each result), so gold deduplicates by entity key.
- 11 races are missing from the CSV (for example Belgian GP 2021) and some drivers are missing from existing races; the API flow adds whole missing races.
- Session dates (FP1–FP3, qualifying, sprint) exist in the CSV only from 2021; the back-fill step takes older ones from the API.
- The source has no data about red flags, so `is_red_flag` is derived: a pit stop of at least 5 minutes, with at least 10 drivers having such a stop in the same race.
- `dim_status.status_group` is our own grouping of the 65 statuses (`STATUS_GROUPS` in `config/config.py`).

See `docs/dataset_analysis.md` for details and evidence.