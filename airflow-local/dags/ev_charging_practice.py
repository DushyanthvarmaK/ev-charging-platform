"""Practice DAG showing the stages of an EV charging ETL workflow."""

from datetime import datetime, timedelta, timezone
import logging

# Airflow is installed in the Docker runtime, not the local project environment.
from airflow.sdk import dag, task  # type: ignore[reportMissingImports]


@dag(
    dag_id="ev_charging_practice",
    description="Practice the task flow and settings for the EV charging ETL pipeline.",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "ev_charging",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["practice", "ev-charging", "etl"],
    doc_md="""
    ## EV charging ETL practice workflow

    Demonstrates the order of extract, transform, load, and dbt stages.
    Tasks currently log their intended stage only; they do not call the API,
    change files, connect to PostgreSQL, or execute dbt.
    """,
)
def ev_charging_practice():
    @task
    def start_workflow() -> str:
        logging.info("Starting the EV charging ETL practice workflow.")
        return "started"

    @task
    def extract_sessions(previous_status: str) -> str:
        logging.info(
            "Extract stage placeholder (previous status: %s). "
            "No API request is made by this practice task.",
            previous_status,
        )
        return "extract stage complete (practice placeholder)"

    @task
    def transform_sessions(extract_status: str) -> str:
        logging.info(
            "Transform stage placeholder (previous status: %s). "
            "No data files are modified by this practice task.",
            extract_status,
        )
        return "transform stage complete (practice placeholder)"

    @task
    def load_sessions(transform_status: str) -> str:
        logging.info(
            "Load stage placeholder (previous status: %s). "
            "No database connection is made by this practice task.",
            transform_status,
        )
        return "load stage complete (practice placeholder)"

    @task
    def run_dbt_tests(load_status: str) -> None:
        logging.info(
            "dbt stage placeholder (previous status: %s). "
            "dbt is not executed by this practice task.",
            load_status,
        )

    run_dbt_tests(load_sessions(transform_sessions(extract_sessions(start_workflow()))))


ev_charging_practice()
