"""Run the EV charging ETL scripts inside the Airflow worker."""

import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv
from psycopg.conninfo import conninfo_to_dict, make_conninfo


ROOT = Path("/opt/ev_charging")
DBT_PROJECT = Path("/opt/ev_charging_dbt")
DBT_EXECUTABLE = "/opt/airflow/dbt-venv/bin/dbt"
compose_dbt_settings = {
    name: os.environ[name]
    for name in ("DBT_PROFILES_DIR", "DBT_PROFILE_HOST")
    if name in os.environ
}
load_dotenv("/run/secrets/etl_env", override=True)
os.environ.update(compose_dbt_settings)


def route_database_host():
    """Translate a Windows-local database host for Docker Desktop."""
    local_hosts = {"localhost", "127.0.0.1", "::1"}
    url = os.getenv("DATABASE_URL")

    if url:
        settings = conninfo_to_dict(url)

        if settings.get("host") in local_hosts:
            os.environ["DATABASE_URL"] = make_conninfo(
                url,
                host="host.docker.internal",
            )
    else:
        host = os.getenv("DB_HOST") or os.getenv("PGHOST")

        if host in local_hosts:
            os.environ["DB_HOST"] = "host.docker.internal"


def check_connection():
    """Check the database and landing table without changing data."""
    if not os.getenv("ACN_API_TOKEN"):
        raise RuntimeError("Missing ACN_API_TOKEN environment variable.")

    sys.path.insert(0, str(ROOT))

    from database import get_connection

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT current_database(), "
                "to_regclass('landing.charging_sessions')"
            )
            database, table = cursor.fetchone()

    print("Database:", database)
    print("Landing table:", table or "NOT FOUND")

    if not table:
        raise RuntimeError(
            "The landing table does not exist in this database."
        )


def run_dbt(*arguments):
    if not os.getenv("DBT_ENV_SECRET_POSTGRES_PASSWORD"):
        for name in ("DB_PASSWORD", "PGPASSWORD", "POSTGRES_PASSWORD"):
            password = os.getenv(name)
            if password:
                os.environ["DBT_ENV_SECRET_POSTGRES_PASSWORD"] = password
                break
        else:
            raise RuntimeError(
                "Missing PostgreSQL password. Set "
                "DBT_ENV_SECRET_POSTGRES_PASSWORD, DB_PASSWORD, "
                "PGPASSWORD, or POSTGRES_PASSWORD."
            )

    profiles_dir = Path(os.getenv("DBT_PROFILES_DIR", ""))
    if not (profiles_dir / "profiles.yml").is_file():
        raise RuntimeError(
            "Missing dbt profiles.yml. Set DBT_PROFILES_DIR to its directory."
        )

    subprocess.run(
        [DBT_EXECUTABLE, *arguments],
        cwd=str(DBT_PROJECT),
        check=True,
    )


scripts = {
    "extract": ("ingest_full.py", ()),
    "extract-incremental": ("ingest_incremental.py", ()),
    "transform": ("transform.py", ()),
    "transform-incremental": ("transform.py", ("--incremental",)),
    "load": ("load.py", ()),
    "load-incremental": ("load.py", ("--incremental",)),
}

dbt_commands = {
    "dbt-debug": ["debug", "--target", "dev"],
    "dbt-build": ["build", "--target", "dev"],
}

if len(sys.argv) != 2 or sys.argv[1] not in {
    *scripts,
    "check",
    *dbt_commands,
}:
    raise SystemExit(
        "Usage: etl_runner.py check|extract|extract-incremental|"
        "transform|transform-incremental|load|load-incremental|"
        "dbt-debug|dbt-build"
    )

step = sys.argv[1]

if step in {"check", "extract-incremental", "load", "load-incremental"}:
    route_database_host()

if step == "check":
    check_connection()
elif step in dbt_commands:
    run_dbt(*dbt_commands[step])
else:
    script, arguments = scripts[step]
    subprocess.run(
        [sys.executable, "-u", str(ROOT / script), *arguments],
        cwd=str(ROOT),
        check=True,
    )