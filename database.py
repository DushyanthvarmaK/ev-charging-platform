import os
from pathlib import Path
from typing import Any

import psycopg
from dotenv import load_dotenv


ENV_FILE = Path(__file__).resolve().with_name(".env")


def _get_env_value(*names: str) -> str | None:
    for name in names:
        value = os.getenv(name)
        if value is not None:
            return value
    return None


def get_connection() -> psycopg.Connection[tuple[Any, ...]]:
    load_dotenv(dotenv_path=ENV_FILE)

    database_url = _get_env_value("DATABASE_URL")
    if database_url:
        return psycopg.connect(database_url)

    connection_settings = {
        "host": _get_env_value("DB_HOST", "PGHOST"),
        "port": _get_env_value("DB_PORT", "PGPORT"),
        "dbname": _get_env_value("DB_NAME", "PGDATABASE", "POSTGRES_DB"),
        "user": _get_env_value("DB_USER", "PGUSER", "POSTGRES_USER"),
        "password": _get_env_value(
            "DB_PASSWORD", "PGPASSWORD", "POSTGRES_PASSWORD"
        ),
    }
    missing_settings = [
        name
        for name, value in connection_settings.items()
        if value is None and name != "port"
    ]
    if missing_settings:
        missing = ", ".join(missing_settings)
        raise RuntimeError(
            "Missing PostgreSQL settings in .env. Set DATABASE_URL or provide "
            f"the required connection settings: {missing}."
        )

    port = connection_settings.pop("port")
    if port is not None:
        connection_settings["port"] = int(port)

    return psycopg.connect(**connection_settings)


def main() -> None:
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database(), current_user")
            database_name, user_name = cursor.fetchone()

    print(f"Connected to database {database_name!r} as user {user_name!r}.")


if __name__ == "__main__":
    main()
