import json
import os
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime, parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlencode, urljoin

from database import get_connection
from dotenv import load_dotenv

from ingest_full import (
    API_BASE_URL,
    START_URL,
    create_session,
    get_next_url,
    request_page,
    validate_page_data,
    write_json_atomically,
)


RAW_DIR = Path("data/raw_incremental")
MANIFEST_PATH = RAW_DIR / "manifest.json"
WATERMARK_SOURCE = "acn_sessions"
LOOKBACK = timedelta(days=7)


def read_watermark():
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT to_regclass('landing.etl_watermarks')")
            if cursor.fetchone()[0] is not None:
                cursor.execute(
                    """
                    SELECT watermark
                    FROM landing.etl_watermarks
                    WHERE source_name = %s
                    """,
                    (WATERMARK_SOURCE,),
                )
                result = cursor.fetchone()
                if result is not None:
                    return result[0]

            cursor.execute(
                "SELECT MAX(connection_time) "
                "FROM landing.charging_sessions"
            )
            result = cursor.fetchone()
            return result[0] if result is not None else None


def parse_connection_time(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("An API session is missing connectionTime.")

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        try:
            parsed = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError) as error:
            raise ValueError("An API session has an invalid connectionTime.") from error

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("An API connectionTime must include a timezone.")
    return parsed.astimezone(timezone.utc)


def build_request_url(watermark):
    if watermark is None:
        return START_URL

    if watermark.tzinfo is None or watermark.utcoffset() is None:
        raise ValueError("The stored watermark must include a timezone.")

    boundary = watermark.astimezone(timezone.utc) - LOOKBACK
    where = f'connectionTime>="{format_datetime(boundary, usegmt=True)}"'
    return urljoin(
        API_BASE_URL,
        "sessions/caltech?" + urlencode({"where": where}),
    )


def clear_previous_batch():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    for path in RAW_DIR.glob("caltech_page*.json"):
        path.unlink()
    MANIFEST_PATH.unlink(missing_ok=True)


def run_ingestion():
    load_dotenv()
    token = os.getenv("ACN_API_TOKEN")
    if not token:
        raise RuntimeError("Missing ACN_API_TOKEN environment variable.")

    watermark = read_watermark()
    next_url = build_request_url(watermark)
    clear_previous_batch()

    record_count = 0
    page_count = 0
    candidate_watermark = watermark

    with create_session(token) as session:
        while next_url is not None:
            page_number = page_count + 1
            response = request_page(session, next_url, page_number)
            try:
                page_data = response.json()
            finally:
                response.close()

            page_path = RAW_DIR / f"caltech_page{page_number}.json"
            validate_page_data(page_data, page_path)
            for record in page_data["_items"]:
                if not isinstance(record, dict):
                    raise ValueError("The API returned a non-object session.")
                connection_time = parse_connection_time(
                    record.get("connectionTime")
                )
                if (
                    candidate_watermark is None
                    or connection_time > candidate_watermark
                ):
                    candidate_watermark = connection_time

            write_json_atomically(page_path, page_data)
            record_count += len(page_data["_items"])
            page_count = page_number
            next_url = get_next_url(page_data)

            print(
                f"Fetched page {page_count}: {len(page_data['_items'])} sessions; "
                f"{record_count} this run.",
                flush=True,
            )

    manifest = {
        "complete": True,
        "transform_complete": False,
        "source": WATERMARK_SOURCE,
        "starting_watermark": (
            watermark.isoformat() if watermark is not None else None
        ),
        "candidate_watermark": (
            candidate_watermark.isoformat()
            if candidate_watermark is not None
            else None
        ),
        "page_count": page_count,
        "record_count": record_count,
    }
    write_json_atomically(MANIFEST_PATH, manifest)
    print(
        f"Incremental extraction complete: {page_count} pages, "
        f"{record_count} sessions. Watermark advances only after loading.",
        flush=True,
    )


if __name__ == "__main__":
    run_ingestion()
