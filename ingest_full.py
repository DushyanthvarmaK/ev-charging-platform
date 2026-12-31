import json
import math
import os
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from email.utils import format_datetime, parsedate_to_datetime
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit

import requests
from dotenv import load_dotenv


API_BASE_URL = "https://ev.caltech.edu/api/v1/"
START_URL = urljoin(API_BASE_URL, "sessions/caltech")
API_HOST = "ev.caltech.edu"

RAW_DIR = Path("data/raw_full")
CHECKPOINT_PATH = RAW_DIR / "checkpoint.json"

# Limit the first run for testing. Set to None to continue through all pages.
MAX_PAGES = None

REQUEST_TIMEOUT = 30
MAX_REQUEST_TIMEOUT = 120
RETRY_BACKOFF_BASE_SECONDS = 1
RETRY_BACKOFF_MAX_SECONDS = 60
RETRYABLE_STATUS_CODES = (408, 429, 500, 502, 503, 504)
FILTERED_RESUME_THRESHOLD = 1000


def validate_api_url(url):
    """Resolve a page link and only allow HTTPS URLs on the ACN API host."""
    if not isinstance(url, str) or not url.strip():
        raise ValueError("The API supplied an empty pagination URL.")

    try:
        absolute_url = urljoin(API_BASE_URL, url)
        parsed_url = urlsplit(absolute_url)
        port = parsed_url.port
    except ValueError:
        raise ValueError("The API supplied an invalid pagination URL.") from None

    if (
        parsed_url.scheme != "https"
        or parsed_url.hostname is None
        or parsed_url.hostname.lower() != API_HOST
        or port not in (None, 443)
        or parsed_url.username is not None
        or parsed_url.password is not None
    ):
        raise ValueError(
            "The API pagination URL must use HTTPS on ev.caltech.edu."
        )

    return absolute_url


def write_json_atomically(path, data):
    """Write JSON to a temporary file beside the destination, then replace it."""
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)
            json.dump(data, temporary_file, indent=2)
            temporary_file.write("\n")
            temporary_file.flush()
            os.fsync(temporary_file.fileno())

        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def read_checkpoint():
    if not CHECKPOINT_PATH.exists():
        return START_URL, 0, 0

    checkpoint = json.loads(CHECKPOINT_PATH.read_text(encoding="utf-8"))
    if not isinstance(checkpoint, dict):
        raise ValueError("The ingestion checkpoint must contain a JSON object.")

    next_url = checkpoint.get("next_url")
    if next_url is not None:
        next_url = validate_api_url(next_url)

    last_completed_page = checkpoint.get("last_completed_page")
    total_downloaded = checkpoint.get("total_downloaded")
    for name, value in (
        ("last_completed_page", last_completed_page),
        ("total_downloaded", total_downloaded),
    ):
        if (
            not isinstance(value, int)
            or isinstance(value, bool)
            or value < 0
        ):
            raise ValueError(
                f"Checkpoint field {name!r} must be a nonnegative integer."
            )

    return next_url, last_completed_page, total_downloaded


def validate_page_data(page_data, page_path):
    if not isinstance(page_data, dict) or not isinstance(
        page_data.get("_items"), list
    ):
        raise ValueError(
            f"Expected an API response with an '_items' list: {page_path}"
        )


def get_next_url(page_data):
    links = page_data.get("_links", {})
    if not isinstance(links, dict):
        raise ValueError("The API response contains invalid pagination links.")

    next_link = links.get("next")
    if next_link is None:
        return None
    if not isinstance(next_link, dict) or "href" not in next_link:
        raise ValueError("The API response contains an invalid next-page link.")

    return validate_api_url(next_link["href"])


def filtered_resume_url(last_completed_page):
    page_path = RAW_DIR / f"caltech_page{last_completed_page}.json"
    if not page_path.exists():
        raise FileNotFoundError(
            f"Cannot determine the resume timestamp; saved page is missing: {page_path}"
        )

    page_data = json.loads(page_path.read_text(encoding="utf-8"))
    validate_page_data(page_data, page_path)
    connection_times = []
    for session in page_data["_items"]:
        value = session.get("connectionTime")
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"Cannot determine the resume timestamp; a session in "
                f"{page_path} has no connectionTime."
            )
        try:
            connection_time = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError) as error:
            raise ValueError(
                f"Cannot parse a connectionTime in {page_path}: {value!r}"
            ) from error
        if connection_time.tzinfo is None:
            connection_time = connection_time.replace(tzinfo=timezone.utc)
        connection_times.append(connection_time.astimezone(timezone.utc))

    if not connection_times:
        raise ValueError(
            f"Cannot determine the resume timestamp; {page_path} has no sessions."
        )

    boundary = format_datetime(max(connection_times), usegmt=True)
    where = f'connectionTime>="{boundary}"'
    url = urljoin(
        API_BASE_URL,
        "sessions/caltech?" + urlencode({"where": where}),
    )
    return validate_api_url(url), boundary


def switch_to_filtered_resume(next_url, last_completed_page, total_downloaded):
    if (
        next_url is None
        or last_completed_page < FILTERED_RESUME_THRESHOLD
        or "where" in parse_qs(urlsplit(next_url).query)
    ):
        return next_url

    filtered_url, boundary = filtered_resume_url(last_completed_page)
    write_json_atomically(
        CHECKPOINT_PATH,
        {
            "next_url": filtered_url,
            "last_completed_page": last_completed_page,
            "total_downloaded": total_downloaded,
        },
    )
    print(
        f"Switching from deep page pagination to a connectionTime filter "
        f"starting at {boundary}; existing pages are preserved.",
        flush=True,
    )
    return filtered_url


def request_page(session, url, page_number):
    attempt = 0
    while True:
        timeout = min(
            REQUEST_TIMEOUT * (2 ** min(attempt, 2)),
            MAX_REQUEST_TIMEOUT,
        )
        try:
            response = session.get(url, timeout=timeout)
        except (requests.Timeout, requests.ConnectionError) as error:
            delay = retry_delay(attempt)
            print(
                f"Page {page_number}: {type(error).__name__} "
                f"after {timeout}s; "
                f"retrying in {delay:.0f}s.",
                flush=True,
            )
            time.sleep(delay)
            attempt += 1
            continue

        if response.status_code in RETRYABLE_STATUS_CODES:
            delay = retry_delay(attempt, response)
            print(
                f"Page {page_number}: HTTP {response.status_code}; "
                f"retrying in {delay:.0f}s.",
                flush=True,
            )
            response.close()
            time.sleep(delay)
            attempt += 1
            continue

        # Authentication and other permanent HTTP failures are not retried.
        response.raise_for_status()
        return response


def retry_delay(attempt, response=None):
    delay = min(
        RETRY_BACKOFF_MAX_SECONDS,
        RETRY_BACKOFF_BASE_SECONDS * (2 ** min(attempt, 10)),
    )
    if response is None:
        return delay

    retry_after = response.headers.get("Retry-After")
    if not retry_after:
        return delay

    try:
        retry_after_seconds = float(retry_after)
        if math.isfinite(retry_after_seconds) and retry_after_seconds >= 0:
            return max(delay, retry_after_seconds)
    except ValueError:
        pass

    try:
        retry_at = parsedate_to_datetime(retry_after)
    except (TypeError, ValueError, OverflowError):
        return delay

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    seconds_until_retry = max(
        0,
        (retry_at - datetime.now(timezone.utc)).total_seconds(),
    )
    return max(delay, seconds_until_retry)


def create_session(token):
    session = requests.Session()
    session.auth = (token, "")
    return session


@contextmanager
def ingestion_lock():
    lock_path = RAW_DIR / ".ingest_full.lock"
    with lock_path.open("a+b") as lock_file:
        if os.name == "nt":
            import msvcrt

            lock_file.seek(0, os.SEEK_END)
            if lock_file.tell() == 0:
                lock_file.write(b"\0")
                lock_file.flush()
            lock_file.seek(0)
            try:
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                raise RuntimeError(
                    "Another full-ingestion process is already running."
                ) from None
            try:
                yield
            finally:
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise RuntimeError(
                    "Another full-ingestion process is already running."
                ) from None
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def main():
    if MAX_PAGES is not None and (
        not isinstance(MAX_PAGES, int)
        or isinstance(MAX_PAGES, bool)
        or MAX_PAGES < 1
    ):
        raise ValueError("MAX_PAGES must be a positive integer or None.")

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    with ingestion_lock():
        run_ingestion()


def run_ingestion():
    next_url, last_completed_page, total_downloaded = read_checkpoint()

    if next_url is None:
        print(
            "Ingestion already complete: "
            f"{last_completed_page} pages, {total_downloaded} records."
        )
        return

    if MAX_PAGES is not None and last_completed_page >= MAX_PAGES:
        print(
            f"Page limit ({MAX_PAGES}) already reached after "
            f"{last_completed_page} pages; {total_downloaded} records saved. "
            "Ingestion is not marked complete; set MAX_PAGES = None to continue."
        )
        return

    next_url = switch_to_filtered_resume(
        next_url,
        last_completed_page,
        total_downloaded,
    )

    load_dotenv()
    token = os.getenv("ACN_API_TOKEN")
    if not token:
        raise RuntimeError("Missing ACN_API_TOKEN environment variable.")

    with create_session(token) as session:
        while next_url is not None:
            if MAX_PAGES is not None and last_completed_page >= MAX_PAGES:
                print(
                    f"Page limit ({MAX_PAGES}) reached after "
                    f"{last_completed_page} pages; {total_downloaded} records saved."
                )
                print(
                    "Ingestion is incomplete. Set MAX_PAGES = None to resume "
                    "through the remaining pages."
                )
                return

            page_number = last_completed_page + 1
            page_path = RAW_DIR / f"caltech_page{page_number}.json"

            # Recover a page saved just before an interruption, even if its
            # checkpoint update did not finish.
            if page_path.exists():
                page_data = json.loads(page_path.read_text(encoding="utf-8"))
                validate_page_data(page_data, page_path)
            else:
                response = request_page(session, next_url, page_number)
                page_data = response.json()
                validate_page_data(page_data, page_path)
                write_json_atomically(page_path, page_data)

            page_records = len(page_data["_items"])
            next_url = get_next_url(page_data)
            total_downloaded += page_records
            last_completed_page = page_number

            # Advance the checkpoint only after this page is safely on disk.
            write_json_atomically(
                CHECKPOINT_PATH,
                {
                    "next_url": next_url,
                    "last_completed_page": last_completed_page,
                    "total_downloaded": total_downloaded,
                },
            )

            print(
                f"Saved page {last_completed_page}: {page_records} records; "
                f"{total_downloaded} total records.",
                flush=True,
            )

            if last_completed_page % 10 == 0:
                print(
                    f"Progress: {last_completed_page} pages completed; "
                    f"{total_downloaded} records saved.",
                    flush=True,
                )

            if next_url is None:
                print(
                    "Full ingestion complete: "
                    f"{last_completed_page} pages, {total_downloaded} records saved."
                )
            elif MAX_PAGES is not None and last_completed_page >= MAX_PAGES:
                print(
                    f"Page limit ({MAX_PAGES}) reached after "
                    f"{last_completed_page} pages; {total_downloaded} records saved."
                )
                print(
                    "Ingestion is incomplete. Set MAX_PAGES = None to resume "
                    "through the remaining pages."
                )
                return


if __name__ == "__main__":
    main()
