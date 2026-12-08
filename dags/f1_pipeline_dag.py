# One DAG for the whole pipeline: schemas first, then two flows (CSV and API) that run in
# parallel and meet in gold. Groups make every stage visible in the graph.
#
#   create_schemas --> csv.bronze --> csv.silver ---------------------------------> gold
#                  \-> api.produce_missing_races --> api.bronze --> api.silver --> api.done -->/
#                                                            \-> api.backfill_csv_silver -/
#   api.produce_missing_races, api.silver and api.backfill_csv_silver also wait for csv.silver
#   (the first two read silver.csv_f1, the third writes into it)
#   gold --> weather.bronze --> weather.silver --> weather.gold   (Open-Meteo, reads gold.dim_race and gold.dim_circuit)
# Runs daily (schedule="@daily"); catchup is off, so missed days are not replayed.
from datetime import timedelta

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, TaskGroup

from f1_api.backfill import backfill_csv_silver
from f1_api.bronze import consume_api_to_bronze
from f1_api.checks import check_api_silver
from f1_api.missing_races import produce_missing_races
from f1_api.silver import load_api_silver
from f1_pipeline.bronze import load_bronze_csv
from f1_pipeline.checks import check_csv, check_gold, check_silver
from f1_pipeline.gold import load_gold_dimensions, load_gold_facts, load_gold_weather
from f1_pipeline.silver import load_silver
from f1_shared.common import list_objects, run_ddl_file
from f1_weather.bronze import load_weather_to_bronze
from f1_weather.checks import check_weather_silver
from f1_weather.silver import load_weather_silver

# Order matters: schemas first, gold last (gold tables reference each other).
DDL_FILES = [
    "00_schemas.sql",
    "01_bronze.sql",
    "02_silver.sql",
    "03_gold.sql",
]

# The task runs when all upstream tasks are finished, whether they succeeded or failed.
TRIGGER_ALL_DONE = "all_done"

with DAG(
    dag_id="f1_pipeline",
    description="Create schemas, load CSV and API data into bronze, silver and gold",
    schedule="@daily",  # triggered daily
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    # Staging tables have fixed names (bronze.csv_f1_staging, silver.csv_f1_staging,
    # silver.api_<table>_staging, gold.<table>_staging) and
    # all API runs share one Kafka
    # consumer group, so two runs must not overlap.
    max_active_runs=1,
    tags=["f1"],
) as dag:

    # Safe to run on every run: the DDL uses CREATE ... IF NOT EXISTS.
    with TaskGroup(group_id="create_schemas") as create_schemas:
        ddl_tasks = [
            PythonOperator(
                task_id=f"run_{file_name.removesuffix('.sql')}",
                python_callable=run_ddl_file,
                op_args=[file_name],  # passed to run_ddl_file(file_name)
            )
            for file_name in DDL_FILES
        ]

        verify = PythonOperator(task_id="verify", python_callable=list_objects)

        # chain: run_00_schemas >> run_01_bronze >> run_02_silver >> run_03_gold >> verify
        for upstream, downstream in zip(ddl_tasks + [verify], ddl_tasks[1:] + [verify]):
            upstream >> downstream

    # CSV flow. Each load starts only if its check passes. If this flow fails, gold does not run.
    with TaskGroup(group_id="csv") as csv_flow:
        with TaskGroup(group_id="bronze") as csv_bronze:
            check_csv_task = PythonOperator(task_id="check_csv", python_callable=check_csv)
            load_csv_to_bronze = PythonOperator(
                task_id="load_csv_to_bronze", python_callable=load_bronze_csv
            )
            check_csv_task >> load_csv_to_bronze

        with TaskGroup(group_id="silver") as csv_silver:
            check_silver_task = PythonOperator(
                task_id="check_silver", python_callable=check_silver
            )
            load_bronze_to_silver = PythonOperator(
                task_id="load_bronze_to_silver", python_callable=load_silver
            )
            check_silver_task >> load_bronze_to_silver

        csv_bronze >> csv_silver

    # API flow. It is optional: if it fails, gold still runs with the CSV data.
    with TaskGroup(group_id="api") as api_flow:
        # Finds the races that the API has and we do not (and the season calendars) and sends
        # them to Kafka. It reads silver.csv_f1, so it waits for the CSV silver load.
        producer = PythonOperator(
            task_id="produce_missing_races", python_callable=produce_missing_races
        )

        with TaskGroup(group_id="bronze") as api_bronze:
            # Runs even if the producer failed half-way: the pages that it already sent are in
            # Kafka and must reach bronze, otherwise the next run would fetch them again.
            PythonOperator(
                task_id="consume_api_to_bronze",
                python_callable=consume_api_to_bronze,
                trigger_rule=TRIGGER_ALL_DONE,
            )

        with TaskGroup(group_id="silver") as api_silver:
            check_api_silver_task = PythonOperator(
                task_id="check_api_silver", python_callable=check_api_silver
            )
            load_api_to_silver = PythonOperator(
                task_id="load_api_to_silver", python_callable=load_api_silver
            )
            check_api_silver_task >> load_api_to_silver

        # Fills the session dates that silver.csv_f1 does not have (older seasons) from the
        # API. It must run after csv.silver, because a CSV load makes those dates empty again.
        backfill = PythonOperator(
            task_id="backfill_csv_silver", python_callable=backfill_csv_silver
        )

        # Succeeds even if the API flow failed, so gold waits for the API flow to finish
        # but is not blocked by its failure. A failed API task stays red in the graph.
        api_done = EmptyOperator(task_id="done", trigger_rule=TRIGGER_ALL_DONE)

        producer >> api_bronze >> api_silver >> api_done
        api_bronze >> backfill >> api_done

    # Gold: the checks run first. Fact tables have foreign keys to the dimensions,
    # so dimensions go before the facts.
    with TaskGroup(group_id="gold") as gold:
        check_gold_task = PythonOperator(task_id="check_gold", python_callable=check_gold)
        dimensions = PythonOperator(
            task_id="load_gold_dimensions", python_callable=load_gold_dimensions
        )
        facts = PythonOperator(task_id="load_gold_facts", python_callable=load_gold_facts)
        check_gold_task >> dimensions >> facts

    # Weather flow (Open-Meteo). It runs after gold, because it reads the coordinates of the
    # circuits and the start of the races from gold.dim_circuit and gold.dim_race.
    with TaskGroup(group_id="weather") as weather_flow:
        with TaskGroup(group_id="bronze") as weather_bronze:
            PythonOperator(
                task_id="load_weather_to_bronze", python_callable=load_weather_to_bronze
            )

        with TaskGroup(group_id="silver") as weather_silver:
            check_weather_silver_task = PythonOperator(
                task_id="check_weather_silver", python_callable=check_weather_silver
            )
            load_weather_to_silver = PythonOperator(
                task_id="load_weather_to_silver", python_callable=load_weather_silver
            )
            check_weather_silver_task >> load_weather_to_silver

        # gold.fact_race_weather needs silver.weather, which does not exist yet when the main
        # gold group runs, so it is built here, after the weather silver load.
        with TaskGroup(group_id="gold") as weather_gold:
            PythonOperator(
                task_id="load_fact_race_weather", python_callable=load_gold_weather
            )

        weather_bronze >> weather_silver >> weather_gold

    create_schemas >> [csv_bronze, producer]
    # The producer compares the API calendar with silver.csv_f1, so it waits for it.
    csv_silver >> producer
    # API silver reads silver.csv_f1 (a race is new if it is not there), so it waits for it.
    csv_silver >> api_silver
    # The backfill writes into silver.csv_f1, so it also waits for the CSV silver load.
    csv_silver >> backfill
    # Gold needs the CSV flow to succeed and the API flow to be finished.
    [csv_silver, api_done] >> gold
    # The weather flow needs the gold dimensions (coordinates and start of the races).
    gold >> weather_flow