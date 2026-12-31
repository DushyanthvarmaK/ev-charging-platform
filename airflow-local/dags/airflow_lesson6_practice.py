"""Practice Airflow retries, sensors, and logs."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import logging

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="airflow_lesson6_practice",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["practice", "lesson6"],
)
def airflow_lesson6_practice():

    @task(retries=1, retry_delay=timedelta(seconds=20))
    def retry_example():
        attempt = get_current_context()["ti"].try_number
        logging.info("Current attempt: %s", attempt)

        if attempt == 1:
            raise RuntimeError(
                "Intentional failure: demonstrating an Airflow retry."
            )

        logging.info("The retry succeeded.")

    @task.sensor(
        poke_interval=20,
        timeout=300,
        mode="reschedule",
    )
    def wait_for_signal() -> bool:
        signal = Path("/opt/airflow/dags/lesson6_ready.flag")
        found = signal.is_file()

        logging.info("Signal file present: %s", found)
        return found

    @task
    def finished():
        logging.info("Lesson 6 practice completed.")

    retry_example() >> wait_for_signal() >> finished()


airflow_lesson6_practice()