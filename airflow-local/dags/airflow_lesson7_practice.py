"""Practice Airflow Variables and Connections."""

import logging
from datetime import datetime, timezone

from airflow.sdk import Connection, Variable, dag, task


@dag(
    dag_id="airflow_lesson7_practice",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["practice", "lesson7"],
)
def airflow_lesson7_practice():

    @task
    def read_variable():
        value = Variable.get("lesson7_environment")
        logging.info("Practice variable: %s", value)

    @task
    def read_connection():
        connection = Connection.get("lesson7_demo_connection")

        logging.info(
            "Practice connection ID: %s",
            connection.conn_id,
        )
        logging.info(
            "Practice connection host: %s",
            connection.host,
        )

    read_variable() >> read_connection()


airflow_lesson7_practice()