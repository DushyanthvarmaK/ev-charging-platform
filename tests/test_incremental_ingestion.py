import csv
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import ingest_incremental
import load
import transform


class _FakeResponse:
    def __init__(self, data):
        self.data = data

    def json(self):
        return self.data

    def close(self):
        pass


class FakeCursor:
    def __init__(self, events):
        self.events = events

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def execute(self, statement, parameters=None):
        if statement == load.UPSERT_WATERMARK_SQL:
            self.events.append("watermark")


class FakeConnection:
    def __init__(self, events):
        self.cursor_instance = FakeCursor(events)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def cursor(self):
        return self.cursor_instance


class IncrementalIngestionTests(unittest.TestCase):
    def test_api_query_uses_overlap_before_saved_watermark(self):
        watermark = datetime(2026, 1, 8, 12, tzinfo=timezone.utc)

        url = ingest_incremental.build_request_url(watermark)

        self.assertEqual(
            parse_qs(urlsplit(url).query)["where"],
            ['connectionTime>="Thu, 01 Jan 2026 12:00:00 GMT"'],
        )

    def test_connection_time_is_normalized_to_utc(self):
        parsed = ingest_incremental.parse_connection_time(
            "2026-01-08T07:00:00-05:00"
        )

        self.assertEqual(parsed, datetime(2026, 1, 8, 12, tzinfo=timezone.utc))

    def test_extract_follows_all_api_pages_and_records_candidate_watermark(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            raw_dir = Path(temp_dir) / "raw_incremental"
            manifest_path = raw_dir / "manifest.json"
            first_page = {
                "_items": [
                    {"connectionTime": "2026-01-08T12:00:00Z"},
                ],
                "_links": {
                    "next": {
                        "href": "/api/v1/sessions/caltech?page=2",
                    },
                },
            }
            second_page = {
                "_items": [
                    {"connectionTime": "2026-01-09T12:00:00Z"},
                ],
                "_links": {},
            }
            responses = [
                _FakeResponse(first_page),
                _FakeResponse(second_page),
            ]
            watermark = datetime(2026, 1, 8, 12, tzinfo=timezone.utc)

            with (
                patch.dict(os.environ, {"ACN_API_TOKEN": "test-token"}),
                patch.object(ingest_incremental, "RAW_DIR", raw_dir),
                patch.object(
                    ingest_incremental,
                    "MANIFEST_PATH",
                    manifest_path,
                ),
                patch.object(
                    ingest_incremental,
                    "read_watermark",
                    return_value=watermark,
                ),
                patch.object(ingest_incremental, "create_session"),
                patch.object(
                    ingest_incremental,
                    "request_page",
                    side_effect=responses,
                ) as request_page,
            ):
                ingest_incremental.run_ingestion()

            self.assertEqual(request_page.call_count, 2)
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertFalse(manifest["transform_complete"])
            self.assertEqual(manifest["record_count"], 2)
            self.assertEqual(manifest["page_count"], 2)
            self.assertEqual(
                manifest["candidate_watermark"],
                "2026-01-09T12:00:00+00:00",
            )

    def test_empty_batch_is_transformed_with_loadable_header(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            raw_dir = root / "raw_incremental"
            output_dir = root / "processed"
            raw_dir.mkdir()
            (raw_dir / "manifest.json").write_text(
                json.dumps(
                    {
                        "complete": True,
                        "transform_complete": False,
                        "source": "acn_sessions",
                        "starting_watermark": None,
                        "candidate_watermark": None,
                        "page_count": 1,
                        "record_count": 0,
                    }
                ),
                encoding="utf-8",
            )
            (raw_dir / "caltech_page1.json").write_text(
                json.dumps({"_items": [], "_links": {}}),
                encoding="utf-8",
            )

            with (
                patch.object(transform, "INCREMENTAL_INPUT_DIR", raw_dir),
                patch.object(transform, "OUTPUT_DIR", output_dir),
                patch.object(
                    transform,
                    "CSV_PATH",
                    output_dir / "charging_sessions.csv",
                ),
                patch.object(
                    transform,
                    "REPORT_PATH",
                    output_dir / "data_quality_report.json",
                ),
            ):
                transform.main(incremental=True)

            with (output_dir / "charging_sessions.csv").open(
                "r",
                encoding="utf-8",
                newline="",
            ) as source:
                self.assertEqual(
                    tuple(next(csv.reader(source))),
                    load.CSV_COLUMNS,
                )

    def test_invalid_incremental_record_does_not_mark_transform_complete(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            raw_dir = root / "raw_incremental"
            output_dir = root / "processed"
            raw_dir.mkdir()
            manifest_path = raw_dir / "manifest.json"
            manifest_path.write_text(
                json.dumps(
                    {
                        "complete": True,
                        "transform_complete": False,
                        "source": "acn_sessions",
                        "starting_watermark": None,
                        "candidate_watermark": "2026-01-08T12:00:00+00:00",
                        "page_count": 1,
                        "record_count": 1,
                    }
                ),
                encoding="utf-8",
            )
            (raw_dir / "caltech_page1.json").write_text(
                json.dumps(
                    {
                        "_items": [
                            {
                                "_id": "record-1",
                                "sessionID": "session-1",
                                "connectionTime": "2026-01-08T12:00:00Z",
                                "disconnectTime": "invalid",
                                "kWhDelivered": 10,
                            }
                        ],
                        "_links": {},
                    }
                ),
                encoding="utf-8",
            )

            with (
                patch.object(transform, "INCREMENTAL_INPUT_DIR", raw_dir),
                patch.object(transform, "OUTPUT_DIR", output_dir),
                patch.object(
                    transform,
                    "CSV_PATH",
                    output_dir / "charging_sessions.csv",
                ),
                patch.object(
                    transform,
                    "REPORT_PATH",
                    output_dir / "data_quality_report.json",
                ),
            ):
                with self.assertRaisesRegex(
                    ValueError,
                    "invalid sessions; load and watermark were not advanced",
                ):
                    transform.main(incremental=True)

            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertFalse(manifest["transform_complete"])

    def test_watermark_write_follows_successful_load(self):
        events = []
        manifest_path = self._manifest_path("2026-01-08T12:00:00+00:00")
        connection = FakeConnection(events)

        with (
            patch.object(load, "get_connection", return_value=connection),
            patch.object(load, "create_staging_table"),
            patch.object(load, "copy_csv_to_staging", return_value=1),
            patch.object(
                load,
                "upsert_staged_rows",
                side_effect=lambda cursor: events.append("load") or 1,
            ),
            patch.object(load, "get_final_row_count", return_value=1),
        ):
            load.load_incremental_to_database(manifest_path=manifest_path)

        self.assertEqual(events, ["load", "watermark"])

    def test_watermark_is_not_written_when_load_fails(self):
        events = []
        manifest_path = self._manifest_path("2026-01-08T12:00:00+00:00")
        connection = FakeConnection(events)

        with (
            patch.object(load, "get_connection", return_value=connection),
            patch.object(load, "create_staging_table"),
            patch.object(load, "copy_csv_to_staging", return_value=1),
            patch.object(
                load,
                "upsert_staged_rows",
                side_effect=RuntimeError("simulated load failure"),
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "simulated load failure"):
                load.load_incremental_to_database(manifest_path=manifest_path)

        self.assertNotIn("watermark", events)

    def _manifest_path(self, watermark):
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        manifest_path = Path(temporary_directory.name) / "manifest.json"
        manifest_path.write_text(
            json.dumps(
                {
                    "complete": True,
                    "transform_complete": True,
                    "source": "acn_sessions",
                    "candidate_watermark": watermark,
                }
            ),
            encoding="utf-8",
        )
        return manifest_path


if __name__ == "__main__":
    unittest.main()
