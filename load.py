import argparse
import ast
import csv
import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from database import get_connection


CSV_PATH = Path(__file__).resolve().parent / "data" / "processed" / "charging_sessions.csv"
CSV_COLUMNS = (
    "_id",
    "userInputs",
    "sessionID",
    "stationID",
    "spaceID",
    "siteID",
    "clusterID",
    "connectionTime",
    "disconnectTime",
    "kWhDelivered",
    "doneChargingTime",
    "timezone",
    "userID",
    "session_duration_minutes",
)

CREATE_STAGING_TABLE_SQL = """
CREATE TEMP TABLE charging_sessions_stage (
    record_id TEXT NOT NULL UNIQUE,
    session_id TEXT NOT NULL UNIQUE,
    station_id TEXT NOT NULL,
    space_id TEXT NOT NULL,
    site_id INTEGER NOT NULL,
    cluster_id INTEGER NOT NULL,
    connection_time TIMESTAMPTZ NOT NULL,
    disconnect_time TIMESTAMPTZ NOT NULL,
    done_charging_time TIMESTAMPTZ,
    kwh_delivered DOUBLE PRECISION NOT NULL,
    timezone TEXT NOT NULL,
    user_id TEXT,
    user_inputs JSONB,
    session_duration_minutes DOUBLE PRECISION NOT NULL
) ON COMMIT DROP
"""

COPY_TO_STAGING_SQL = """
COPY pg_temp.charging_sessions_stage (
    record_id,
    user_inputs,
    session_id,
    station_id,
    space_id,
    site_id,
    cluster_id,
    connection_time,
    disconnect_time,
    kwh_delivered,
    done_charging_time,
    timezone,
    user_id,
    session_duration_minutes
) FROM STDIN
"""

UPSERT_SQL = """
INSERT INTO landing.charging_sessions AS existing (
    record_id,
    session_id,
    station_id,
    space_id,
    site_id,
    cluster_id,
    connection_time,
    disconnect_time,
    done_charging_time,
    kwh_delivered,
    timezone,
    user_id,
    user_inputs,
    session_duration_minutes
)
SELECT
    staged.record_id,
    staged.session_id,
    staged.station_id,
    staged.space_id,
    staged.site_id,
    staged.cluster_id,
    staged.connection_time,
    staged.disconnect_time,
    staged.done_charging_time,
    staged.kwh_delivered,
    staged.timezone,
    staged.user_id,
    staged.user_inputs,
    staged.session_duration_minutes
FROM pg_temp.charging_sessions_stage AS staged
ON CONFLICT (session_id) DO UPDATE SET
    record_id = EXCLUDED.record_id,
    station_id = EXCLUDED.station_id,
    space_id = EXCLUDED.space_id,
    site_id = EXCLUDED.site_id,
    cluster_id = EXCLUDED.cluster_id,
    connection_time = EXCLUDED.connection_time,
    disconnect_time = EXCLUDED.disconnect_time,
    done_charging_time = EXCLUDED.done_charging_time,
    kwh_delivered = EXCLUDED.kwh_delivered,
    timezone = EXCLUDED.timezone,
    user_id = EXCLUDED.user_id,
    user_inputs = EXCLUDED.user_inputs,
    session_duration_minutes = EXCLUDED.session_duration_minutes,
    loaded_at = CURRENT_TIMESTAMP
WHERE (
    existing.record_id,
    existing.station_id,
    existing.space_id,
    existing.site_id,
    existing.cluster_id,
    existing.connection_time,
    existing.disconnect_time,
    existing.done_charging_time,
    existing.kwh_delivered,
    existing.timezone,
    existing.user_id,
    existing.user_inputs,
    existing.session_duration_minutes
) IS DISTINCT FROM (
    EXCLUDED.record_id,
    EXCLUDED.station_id,
    EXCLUDED.space_id,
    EXCLUDED.site_id,
    EXCLUDED.cluster_id,
    EXCLUDED.connection_time,
    EXCLUDED.disconnect_time,
    EXCLUDED.done_charging_time,
    EXCLUDED.kwh_delivered,
    EXCLUDED.timezone,
    EXCLUDED.user_id,
    EXCLUDED.user_inputs,
    EXCLUDED.session_duration_minutes
)
"""

CREATE_WATERMARK_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS landing.etl_watermarks (
    source_name TEXT PRIMARY KEY,
    watermark TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
)
"""

UPSERT_WATERMARK_SQL = """
INSERT INTO landing.etl_watermarks (source_name, watermark)
VALUES (%s, %s)
ON CONFLICT (source_name) DO UPDATE SET
    watermark = GREATEST(
        landing.etl_watermarks.watermark,
        EXCLUDED.watermark
    ),
    updated_at = CURRENT_TIMESTAMP
"""

INCREMENTAL_MANIFEST_PATH = (
    Path(__file__).resolve().parent
    / "data"
    / "raw_incremental"
    / "manifest.json"
)


@dataclass(frozen=True)
class LoadReport:
    input_count: int
    affected_count: int
    unchanged_count: int
    final_database_row_count: int


def _nullable_text(value: str | None) -> str | None:
    if value is None or not value.strip():
        return None
    return value


def _required_text(
    value: str | None,
    column: str,
    row_number: int,
) -> str:
    parsed = _nullable_text(value)
    if parsed is None:
        raise ValueError(
            f"CSV row {row_number} has no value for required column {column!r}."
        )
    return parsed


def _parse_integer(
    value: str | None,
    column: str,
    row_number: int,
) -> int:
    parsed = _nullable_text(value)
    if parsed is None:
        raise ValueError(
            f"CSV row {row_number} has no value for required column {column!r}."
        )
    try:
        return int(parsed)
    except ValueError as error:
        raise ValueError(
            f"CSV row {row_number} has an invalid integer in {column!r}."
        ) from error


def _parse_float(
    value: str | None,
    column: str,
    row_number: int,
) -> float:
    parsed = _nullable_text(value)
    if parsed is None:
        raise ValueError(
            f"CSV row {row_number} has no value for required column {column!r}."
        )
    try:
        number = float(parsed)
    except ValueError as error:
        raise ValueError(
            f"CSV row {row_number} has an invalid number in {column!r}."
        ) from error
    if not math.isfinite(number):
        raise ValueError(
            f"CSV row {row_number} has a non-finite number in {column!r}."
        )
    return number


def _parse_utc_timestamp(
    value: str | None,
    column: str,
    row_number: int,
    required: bool,
) -> datetime | None:
    parsed = _nullable_text(value)
    if parsed is None:
        if required:
            raise ValueError(
                f"CSV row {row_number} has no value for required column {column!r}."
            )
        return None

    try:
        timestamp = datetime.fromisoformat(parsed.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(
            f"CSV row {row_number} has an invalid timestamp in {column!r}."
        ) from error

    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError(
            f"CSV row {row_number} has a timestamp without a UTC offset "
            f"in {column!r}."
        )
    return timestamp.astimezone(timezone.utc)


def _parse_user_inputs(value: str | None, row_number: int) -> Jsonb | None:
    parsed_value = _nullable_text(value)
    if parsed_value is None:
        return None

    try:
        user_inputs = ast.literal_eval(parsed_value)
    except (SyntaxError, ValueError, RecursionError) as error:
        raise ValueError(
            f"CSV row {row_number} contains invalid userInputs data."
        ) from error

    if not isinstance(user_inputs, list):
        raise ValueError(
            f"CSV row {row_number} userInputs must be a list or missing."
        )
    try:
        json.dumps(user_inputs, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise ValueError(
            f"CSV row {row_number} userInputs cannot be represented as JSON."
        ) from error
    return Jsonb(user_inputs)


def map_csv_row(row: dict[str, str | None], row_number: int) -> tuple[Any, ...]:
    return (
        _required_text(row.get("_id"), "_id", row_number),
        _parse_user_inputs(row.get("userInputs"), row_number),
        _required_text(row.get("sessionID"), "sessionID", row_number),
        _required_text(row.get("stationID"), "stationID", row_number),
        _required_text(row.get("spaceID"), "spaceID", row_number),
        _parse_integer(row.get("siteID"), "siteID", row_number),
        _parse_integer(row.get("clusterID"), "clusterID", row_number),
        _parse_utc_timestamp(
            row.get("connectionTime"), "connectionTime", row_number, required=True
        ),
        _parse_utc_timestamp(
            row.get("disconnectTime"), "disconnectTime", row_number, required=True
        ),
        _parse_float(row.get("kWhDelivered"), "kWhDelivered", row_number),
        _parse_utc_timestamp(
            row.get("doneChargingTime"),
            "doneChargingTime",
            row_number,
            required=False,
        ),
        _required_text(row.get("timezone"), "timezone", row_number),
        _nullable_text(row.get("userID")),
        _parse_float(
            row.get("session_duration_minutes"),
            "session_duration_minutes",
            row_number,
        ),
    )


def validate_csv_header(fieldnames: list[str] | None) -> None:
    if fieldnames is None:
        raise ValueError("The input CSV is empty or has no header.")
    if len(fieldnames) != len(set(fieldnames)):
        raise ValueError("The input CSV contains duplicate column names.")
    if set(fieldnames) != set(CSV_COLUMNS):
        missing = sorted(set(CSV_COLUMNS) - set(fieldnames))
        unexpected = sorted(set(fieldnames) - set(CSV_COLUMNS))
        raise ValueError(
            f"Unexpected CSV columns; missing={missing}, unexpected={unexpected}."
        )


def create_staging_table(cursor: psycopg.Cursor[Any]) -> None:
    cursor.execute(CREATE_STAGING_TABLE_SQL)


def copy_csv_to_staging(
    cursor: psycopg.Cursor[Any],
    csv_path: Path = CSV_PATH,
    allow_empty: bool = False,
) -> int:
    input_count = 0
    with csv_path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        validate_csv_header(reader.fieldnames)

        with cursor.copy(COPY_TO_STAGING_SQL) as copy:
            for row_number, row in enumerate(reader, start=2):
                if None in row:
                    raise ValueError(
                        f"CSV row {row_number} has more fields than its header."
                    )
                if any(value is None for value in row.values()):
                    raise ValueError(
                        f"CSV row {row_number} has fewer fields than its header."
                    )
                copy.write_row(map_csv_row(row, row_number))
                input_count += 1

    if input_count == 0 and not allow_empty:
        raise ValueError(f"The input CSV contains no session records: {csv_path}")
    return input_count


def upsert_staged_rows(cursor: psycopg.Cursor[Any]) -> int:
    cursor.execute(UPSERT_SQL)
    if cursor.rowcount < 0:
        raise RuntimeError("PostgreSQL did not report the number of affected rows.")
    return cursor.rowcount


def get_final_row_count(cursor: psycopg.Cursor[Any]) -> int:
    cursor.execute("SELECT count(*) FROM landing.charging_sessions")
    result = cursor.fetchone()
    if result is None:
        raise RuntimeError("Could not read the final charging-session row count.")
    return int(result[0])


def load_csv_to_database(csv_path: Path = CSV_PATH) -> LoadReport:
    with get_connection() as connection:
        with connection.cursor() as cursor:
            create_staging_table(cursor)
            input_count = copy_csv_to_staging(cursor, csv_path)
            affected_count = upsert_staged_rows(cursor)
            unchanged_count = input_count - affected_count
            if unchanged_count < 0:
                raise RuntimeError(
                    "The database reported more affected rows than input records."
                )
            final_database_row_count = get_final_row_count(cursor)

    return LoadReport(
        input_count=input_count,
        affected_count=affected_count,
        unchanged_count=unchanged_count,
        final_database_row_count=final_database_row_count,
    )


def load_incremental_to_database(
    csv_path: Path = CSV_PATH,
    manifest_path: Path = INCREMENTAL_MANIFEST_PATH,
) -> LoadReport:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if (
        not isinstance(manifest, dict)
        or manifest.get("complete") is not True
        or manifest.get("transform_complete") is not True
        or manifest.get("source") != "acn_sessions"
    ):
        raise ValueError("The incremental extraction manifest is invalid.")

    candidate_value = manifest.get("candidate_watermark")
    candidate_watermark = (
        _parse_utc_timestamp(
            candidate_value,
            "candidate_watermark",
            row_number=1,
            required=True,
        )
        if candidate_value is not None
        else None
    )

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(CREATE_WATERMARK_TABLE_SQL)
            create_staging_table(cursor)
            input_count = copy_csv_to_staging(
                cursor,
                csv_path,
                allow_empty=True,
            )
            affected_count = upsert_staged_rows(cursor) if input_count else 0
            unchanged_count = input_count - affected_count
            if unchanged_count < 0:
                raise RuntimeError(
                    "The database reported more affected rows than input records."
                )
            final_database_row_count = get_final_row_count(cursor)

            if candidate_watermark is not None:
                cursor.execute(
                    UPSERT_WATERMARK_SQL,
                    ("acn_sessions", candidate_watermark),
                )

    return LoadReport(
        input_count=input_count,
        affected_count=affected_count,
        unchanged_count=unchanged_count,
        final_database_row_count=final_database_row_count,
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Load the current batch and commit its watermark atomically.",
    )
    arguments = parser.parse_args()
    report = (
        load_incremental_to_database()
        if arguments.incremental
        else load_csv_to_database()
    )
    print(f"Input records: {report.input_count}")
    print(f"Inserted or updated: {report.affected_count}")
    print(f"Unchanged: {report.unchanged_count}")
    print(f"Final database rows: {report.final_database_row_count}")
    if report.input_count == 0:
        print("No new sessions in this batch.")


if __name__ == "__main__":
    main()
