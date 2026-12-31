import argparse
import json
import math
from datetime import datetime
from pathlib import Path

import pandas as pd

from ingest_full import write_json_atomically


SAMPLE_INPUT_FILES = [
    Path("data/raw/caltech_page1.json"),
    Path("data/raw/caltech_page2.json"),
    Path("data/raw/caltech_page3.json"),
]
FULL_INPUT_DIR = Path("data/raw_full")
INCREMENTAL_INPUT_DIR = Path("data/raw_incremental")
OUTPUT_DIR = Path("data/processed")
CSV_PATH = OUTPUT_DIR / "charging_sessions.csv"
REPORT_PATH = OUTPUT_DIR / "data_quality_report.json"
OUTPUT_COLUMNS = (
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
REQUIRED_COLUMNS = {
    "_id",
    "sessionID",
    "connectionTime",
    "disconnectTime",
    "kWhDelivered",
}


def get_input_files(incremental=False):
    if incremental:
        manifest_path = INCREMENTAL_INPUT_DIR / "manifest.json"
        if not manifest_path.is_file():
            raise FileNotFoundError(
                "Incremental extraction manifest is missing; "
                "run extraction before transformation."
            )
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if (
            not isinstance(manifest, dict)
            or manifest.get("complete") is not True
            or manifest.get("source") != "acn_sessions"
        ):
            raise ValueError("Incremental extraction is incomplete.")

        input_files = sorted(
            INCREMENTAL_INPUT_DIR.glob("caltech_page*.json"),
            key=lambda path: int(path.stem[len("caltech_page") :]),
        )
        page_count = manifest.get("page_count")
        if (
            not isinstance(page_count, int)
            or isinstance(page_count, bool)
            or page_count != len(input_files)
        ):
            raise ValueError(
                "Incremental page files do not match the extraction manifest."
            )
        return input_files

    full_dataset_files = sorted(
        FULL_INPUT_DIR.glob("caltech_page*.json"),
        key=lambda path: int(path.stem[len("caltech_page") :]),
    )
    return full_dataset_files or SAMPLE_INPUT_FILES


def load_sessions(input_files):
    sessions = []

    for input_file in input_files:
        response_data = json.loads(input_file.read_text(encoding="utf-8"))
        if not isinstance(response_data, dict) or not isinstance(
            response_data.get("_items"), list
        ):
            raise ValueError(
                f"Expected a JSON object with an '_items' list: {input_file}"
            )

        page_sessions = response_data["_items"]
        if any(not isinstance(session, dict) for session in page_sessions):
            raise ValueError(f"Expected every item to be a session object: {input_file}")
        sessions.extend(page_sessions)

    return sessions


def main(incremental=False):
    input_files = get_input_files(incremental=incremental)
    records = load_sessions(input_files)
    if incremental:
        manifest = json.loads(
            (INCREMENTAL_INPUT_DIR / "manifest.json").read_text(
                encoding="utf-8"
            )
        )
        if manifest.get("record_count") != len(records):
            raise ValueError(
                "Incremental session files do not match the extraction manifest."
            )

    sessions = pd.DataFrame(records)
    if not records and incremental:
        sessions = pd.DataFrame(columns=OUTPUT_COLUMNS)

    missing_columns = REQUIRED_COLUMNS - set(sessions.columns)
    if missing_columns:
        missing = ", ".join(sorted(missing_columns))
        raise ValueError(f"Session data is missing required columns: {missing}")

    duplicate_mask = pd.Series(False, index=sessions.index)
    duplicate_counts = {}
    for column in ("_id", "sessionID"):
        normalized_ids = sessions[column].fillna("").astype(str).str.strip()
        has_id = normalized_ids.ne("")
        duplicate_rows = has_id & normalized_ids.duplicated(keep="first")
        duplicate_mask |= duplicate_rows
        duplicate_counts[column] = int(duplicate_rows.sum())

    connection_time = pd.to_datetime(
        sessions["connectionTime"], errors="coerce", utc=True
    )
    disconnect_time = pd.to_datetime(
        sessions["disconnectTime"], errors="coerce", utc=True
    )
    invalid_connection_time = connection_time.isna()
    invalid_disconnect_time = disconnect_time.isna()
    disconnect_before_connection = (
        connection_time.notna()
        & disconnect_time.notna()
        & disconnect_time.lt(connection_time)
    )
    if "doneChargingTime" in sessions.columns:
        original_done_charging_time = sessions["doneChargingTime"]
        has_done_charging_time = (
            original_done_charging_time.notna()
            & original_done_charging_time.astype("string")
            .str.strip()
            .ne("")
            .fillna(False)
        )
        done_charging_time = pd.to_datetime(
            original_done_charging_time, errors="coerce", utc=True
        )
        invalid_done_charging_time = (
            has_done_charging_time & done_charging_time.isna()
        )
        sessions["doneChargingTime"] = done_charging_time
    else:
        invalid_done_charging_time = pd.Series(False, index=sessions.index)

    energy = pd.to_numeric(sessions["kWhDelivered"], errors="coerce")
    invalid_energy = ~energy.map(math.isfinite) | energy.lt(0)
    invalid_timestamp = (
        invalid_connection_time
        | invalid_disconnect_time
        | disconnect_before_connection
        | invalid_done_charging_time
    )
    invalid_record = invalid_timestamp | invalid_energy
    keep_record = ~duplicate_mask & ~invalid_record

    sessions["connectionTime"] = connection_time
    sessions["disconnectTime"] = disconnect_time
    sessions["kWhDelivered"] = energy
    sessions["session_duration_minutes"] = (
        disconnect_time - connection_time
    ).dt.total_seconds() / 60
    clean_sessions = sessions.loc[keep_record].copy()

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    report = {
        "input_files": [str(path) for path in input_files],
        "records_read": int(len(sessions)),
        "records_written": int(len(clean_sessions)),
        "duplicate_records_detected": int(duplicate_mask.sum()),
        "duplicate_records_by_key": duplicate_counts,
        "invalid_connection_time_records": int(invalid_connection_time.sum()),
        "invalid_disconnect_time_records": int(invalid_disconnect_time.sum()),
        "disconnect_before_connection_records": int(
            disconnect_before_connection.sum()
        ),
        "invalid_done_charging_time_records": int(
            invalid_done_charging_time.sum()
        ),
        "invalid_timestamp_records": int(invalid_timestamp.sum()),
        "invalid_energy_records": int(invalid_energy.sum()),
        "invalid_records_removed": int(invalid_record.sum()),
        "records_removed_total": int((duplicate_mask | invalid_record).sum()),
        "csv_output": str(CSV_PATH),
    }

    if incremental and report["invalid_records_removed"]:
        REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")
        raise ValueError(
            f"Incremental batch contains {report['invalid_records_removed']} "
            "invalid sessions; load and watermark were not advanced."
        )

    if incremental:
        clean_sessions.reindex(columns=OUTPUT_COLUMNS).to_csv(
            CSV_PATH,
            index=False,
        )
    else:
        clean_sessions.to_csv(CSV_PATH, index=False)
    REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")

    if incremental:
        manifest_path = INCREMENTAL_INPUT_DIR / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        starting_value = manifest.get("starting_watermark")
        candidate_watermark = None
        if starting_value is not None:
            candidate_watermark = datetime.fromisoformat(
                starting_value.replace("Z", "+00:00")
            )
            if (
                candidate_watermark.tzinfo is None
                or candidate_watermark.utcoffset() is None
            ):
                raise ValueError(
                    "The extraction starting watermark must include a timezone."
                )

        if not clean_sessions.empty:
            latest_clean_time = clean_sessions["connectionTime"].max().to_pydatetime()
            if (
                candidate_watermark is None
                or latest_clean_time > candidate_watermark
            ):
                candidate_watermark = latest_clean_time

        manifest["candidate_watermark"] = (
            candidate_watermark.isoformat()
            if candidate_watermark is not None
            else None
        )
        manifest["transform_complete"] = True
        manifest["transformed_record_count"] = int(len(clean_sessions))
        write_json_atomically(manifest_path, manifest)

    print(f"Records read: {report['records_read']}")
    print(f"Clean records written: {report['records_written']}")
    print(f"Duplicates detected: {report['duplicate_records_detected']}")
    print(f"CSV saved to: {CSV_PATH}")
    print(f"Data-quality report saved to: {REPORT_PATH}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Transform only the current incremental extraction batch.",
    )
    arguments = parser.parse_args()
    main(incremental=arguments.incremental)
