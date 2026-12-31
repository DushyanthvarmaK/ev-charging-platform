"""Airflow DAG for the EV charging Python ETL pipeline."""

from datetime import datetime, timedelta, timezone

from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


@dag(
    dag_id="ev_charging_etl",
    description="Refresh ACN charging sessions, load them, and run dbt.",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "ev_charging",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["ev-charging", "etl"],
)
def ev_charging_etl():
    project_dir = "/opt/ev_charging"

    python = "/opt/airflow/etl-venv/bin/python"
    runner = "/opt/airflow/etl_runner.py"
    command = f"{python} -u {runner}"

    preflight = BashOperator(
        task_id="preflight",
        bash_command=f"{command} check",
        cwd=project_dir,
        do_xcom_push=False,
        skip_on_exit_code=None,
    )

    extract = BashOperator(
        task_id="extract",
        bash_command=f"{command} extract-incremental",
        cwd=project_dir,
        do_xcom_push=False,
        skip_on_exit_code=None,
    )

    transform = BashOperator(
        task_id="transform",
        bash_command=f"{command} transform-incremental",
        cwd=project_dir,
        do_xcom_push=False,
        skip_on_exit_code=None,
    )

    load = BashOperator(
        task_id="load",
        bash_command=f"{command} load-incremental",
        cwd=project_dir,
        do_xcom_push=False,
        skip_on_exit_code=None,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{command} dbt-build",
        cwd=project_dir,
        do_xcom_push=False,
        skip_on_exit_code=None,
    )

    preflight >> extract >> transform >> load >> dbt_build


ev_charging_etl()