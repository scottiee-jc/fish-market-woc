import hashlib
import json
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, call, patch

import requests

from scripts import mock_api
from src.ingestion import ingest_api


def response(url, body, status=200):
    result = requests.Response()
    result.status_code = status
    result.url = url
    result._content = body
    return result


class FakeBucket:
    name = "test-bucket"

    def __init__(self):
        self.objects = {}

    def blob(self, key):
        bucket = self

        class Blob:
            def upload_from_string(self, data, content_type):
                bucket.objects[key] = (data, content_type)

        return Blob()


class IngestApiTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.bronze = Path(self.temp_dir.name) / "bronze"

    def test_ingests_all_pages_from_mock_api(self):
        class QuietHandler(mock_api.Handler):
            def log_message(self, fmt, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), QuietHandler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            bucket = FakeBucket()
            with patch.object(mock_api, "FAILURE_RATE", 0), requests.Session() as session:
                ingest_api.ingest(session, bucket, f"http://127.0.0.1:{server.server_port}", self.bronze)
            review_pages = [
                json.loads(path.read_text())
                for path in self.bronze.glob("api_reviews/ingest_date=*/batch=*/*.json")
                if not path.name.endswith(".meta.json")
            ]
            self.assertEqual(len(review_pages), 18)
            self.assertEqual(sum(len(page["data"]) for page in review_pages), len(mock_api.REVIEWS))
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_incremental_load_against_mock_api(self):
        class QuietHandler(mock_api.Handler):
            def log_message(self, fmt, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), QuietHandler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}"
            with patch.object(mock_api, "FAILURE_RATE", 0), requests.Session() as session:
                with patch.object(mock_api, "AS_OF", "2025-06-30"):
                    first_batch = ingest_api.ingest(session, None, url, self.bronze)
                first_watermark = ingest_api.storage.fetch_watermark(self.bronze)
                with patch.object(mock_api, "AS_OF", "2025-12-31"):
                    second_batch = ingest_api.ingest(session, None, url, self.bronze)
                    third_batch = ingest_api.ingest(session, None, url, self.bronze)

            def reviews_for(batch):
                reviews = []
                for path in self.bronze.glob(f"api_reviews/ingest_date=*/batch={batch}/reviews_{batch}_page_*.json"):
                    if not path.name.endswith(".meta.json"):
                        reviews.extend(json.loads(path.read_text())["data"])
                return reviews

            first = reviews_for(first_batch)
            second = reviews_for(second_batch)
            third = reviews_for(third_batch)
            self.assertTrue(first)
            self.assertTrue(second)
            self.assertEqual(third, [])
            self.assertEqual(first_watermark, max(review["posted_at"] for review in first))
            self.assertTrue(all(review["posted_at"] > first_watermark for review in second))
            expected = [review for review in mock_api.REVIEWS if review["posted_at"][:10] <= "2025-12-31"]
            self.assertCountEqual(
                [review["review_id"] for review in first + second],
                [review["review_id"] for review in expected],
            )
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_pagination_uploads_exact_responses_and_metadata(self):
        bodies = [
            b'{"data": [{"fish": "cod"}]}\n',
            b'{"data": []}',
            b'{"page": 1, "next_page": 2, "data": [{"posted_at": "2025-01-03T00:00:00"}]}',
            b'{"page": 2, "next_page": null, "data": [{"posted_at": "2025-01-02T00:00:00"}]}',
        ]
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", bodies[0]),
            response("http://mock/prices", bodies[1]),
            response("http://mock/reviews?page=1", bodies[2]),
            response("http://mock/reviews?page=2", bodies[3]),
        ]
        bucket = FakeBucket()
        batch_id = ingest_api.ingest(session, bucket, "http://mock/", self.bronze)

        data_files = [path for path in self.bronze.glob("api_*/ingest_date=*/batch=*/*.json")
                      if not path.name.endswith(".meta.json")]
        self.assertEqual(len(data_files), 4)
        self.assertCountEqual([path.read_bytes() for path in data_files], bodies)
        for local_path in data_files:
            self.assertIn(batch_id, local_path.name)
            content = local_path.read_bytes()
            metadata = json.loads(Path(f"{local_path}.meta.json").read_text())
            self.assertEqual(metadata["file_checksum_sha256"], hashlib.sha256(content).hexdigest())
            self.assertEqual(metadata["batch_id"], batch_id)
        self.assertEqual(ingest_api.storage.fetch_watermark(self.bronze), "2025-01-03T00:00:00")
        self.assertEqual(bucket.objects, {})
        self.assertEqual(session.get.call_args_list[-2:], [
            call("http://mock/reviews", params={"page": 1}, timeout=30),
            call("http://mock/reviews", params={"page": 2}, timeout=30),
        ])

    @patch.object(ingest_api.fetch_json.retry, "sleep")
    def test_503_retries_exponentially_then_succeeds(self, sleep):
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b"{}", 503),
            response("http://mock/fish", b"{}", 503),
            response("http://mock/fish", b'{"data": []}'),
        ]
        with self.assertLogs(ingest_api.LOGGER, level="WARNING") as logs:
            ingest_api.fetch_json(session, "http://mock/fish")
        self.assertEqual([float(c.args[0]) for c in sleep.call_args_list], [1, 2])
        self.assertEqual(len(logs.output), 2)

    @patch.object(ingest_api.fetch_json.retry, "sleep")
    def test_503_stops_after_maximum_attempts(self, sleep):
        session = Mock()
        session.get.return_value = response("http://mock/fish", b"{}", 503)
        with self.assertLogs(ingest_api.LOGGER, level="WARNING") as logs:
            with self.assertRaises(requests.HTTPError):
                ingest_api.fetch_json(session, "http://mock/fish")
        self.assertEqual(session.get.call_count, 5)
        self.assertEqual([float(c.args[0]) for c in sleep.call_args_list], [1, 2, 4, 8])
        self.assertEqual(len(logs.output), 4)

    @patch.object(ingest_api.fetch_json.retry, "sleep")
    def test_other_http_errors_are_not_retried(self, sleep):
        session = Mock()
        session.get.return_value = response("http://mock/fish", b"{}", 404)
        with self.assertRaises(requests.HTTPError):
            ingest_api.fetch_json(session, "http://mock/fish")
        self.assertEqual(session.get.call_count, 1)
        sleep.assert_not_called()

    def test_repeated_page_stops_instead_of_looping(self):
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [], "next_page": 1}'),
        ]
        with self.assertRaisesRegex(ValueError, "repeated reviews page"):
            ingest_api.ingest(session, FakeBucket(), "http://mock", self.bronze)
        self.assertEqual(session.get.call_count, 3)

    def test_local_write_error_propagates(self):
        session = Mock()
        session.get.return_value = response("http://mock/fish", b'{"data": []}')
        with patch.object(Path, "write_bytes", side_effect=OSError("write failed")):
            with self.assertRaisesRegex(OSError, "write failed"):
                ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertFalse((self.bronze / "_state" / "reviews_watermark.json").exists())

    def test_local_write_error_prevents_gcs_upload(self):
        session = Mock()
        session.get.return_value = response("http://mock/fish", b'{"data": []}')
        self.bronze.write_text("not a directory")
        bucket = Mock()
        with self.assertRaises(OSError):
            ingest_api.ingest(session, bucket, "http://mock", self.bronze)
        bucket.blob.assert_not_called()

    def test_bronze_path_environment_override(self):
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [], "next_page": null}'),
        ]
        with patch.dict("os.environ", {"BRONZE_PATH": str(self.bronze)}):
            ingest_api.ingest(session, FakeBucket(), "http://mock")
        self.assertEqual(len(list(self.bronze.rglob("*.json"))), 5)

    @patch.object(ingest_api.fetch_json.retry, "sleep")
    def test_reports_counts_retries_and_duration_for_each_run(self, sleep):
        session = Mock()
        fish = response("http://mock/fish", b'{"data": [1, 2]}')
        prices = response("http://mock/prices", b'{"data": [1]}')
        session.get.side_effect = [
            response("http://mock/fish", b"{}", 503),
            response("http://mock/fish", b"{}", 503),
            fish,
            prices,
            response("http://mock/reviews?page=1",
                     b'{"data": [{"posted_at": "2025-01-01T00:00:00"}], "next_page": 2}'),
            response("http://mock/reviews?page=2",
                     b'{"data": [{"posted_at": "2025-01-02T00:00:00"}], "next_page": null}'),
        ]
        with patch("src.ingestion.ingest_api.monotonic", side_effect=[10, 12.5]):
            first = ingest_api.ingest(session, None, "http://mock", self.bronze)
        report = json.loads((self.bronze / "_reports" / f"{first}.json").read_text())
        self.assertEqual(report["batch_id"], first)
        self.assertEqual(report["retries"], 2)
        self.assertEqual(report["duration_seconds"], 2.5)
        self.assertEqual(report["sources"], {
            "fish": {"records_received": 2, "records_landed": 2},
            "prices": {"records_received": 1, "records_landed": 1},
            "reviews": {"records_received": 2, "records_landed": 2},
        })
        self.assertEqual(sleep.call_count, 2)

        session.get.side_effect = [
            fish, prices, response("http://mock/reviews", b'{"data": [], "next_page": null}'),
        ]
        second = ingest_api.ingest(session, None, "http://mock", self.bronze)
        report = json.loads((self.bronze / "_reports" / f"{second}.json").read_text())
        self.assertEqual(report["retries"], 0)
        self.assertEqual(report["sources"], {
            "fish": {"records_received": 2, "records_landed": 0},
            "prices": {"records_received": 1, "records_landed": 0},
            "reviews": {"records_received": 0, "records_landed": 0},
        })
        self.assertGreaterEqual(report["duration_seconds"], 0)

    def test_failed_run_has_no_success_report(self):
        session = Mock()
        session.get.return_value = response("http://mock/fish", b"{}", 500)
        with self.assertRaises(requests.HTTPError):
            ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertEqual(list((self.bronze / "_reports").glob("*.json")), [])

    def test_report_write_error_is_not_silenced(self):
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews", b'{"data": [], "next_page": null}'),
        ]
        original_write_text = Path.write_text

        def write_text(path, *args, **kwargs):
            if path.parent.name == "_reports":
                raise OSError("report failed")
            return original_write_text(path, *args, **kwargs)

        with patch.object(Path, "write_text", write_text):
            with self.assertRaisesRegex(OSError, "report failed"):
                ingest_api.ingest(session, None, "http://mock", self.bronze)

    def test_incremental_pages_use_same_watermark_and_empty_run_keeps_it(self):
        ingest_api.storage.save_watermark(self.bronze, "2025-01-01T00:00:00", "old")
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [{"posted_at": "2025-03-01T00:00:00"}], "next_page": 2}'),
            response("http://mock/reviews?page=2", b'{"data": [{"posted_at": "2025-02-01T00:00:00"}], "next_page": null}'),
        ]
        ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertEqual(session.get.call_args_list[-2:], [
            call("http://mock/reviews", params={"page": 1, "since": "2025-01-01T00:00:00"}, timeout=30),
            call("http://mock/reviews", params={"page": 2, "since": "2025-01-01T00:00:00"}, timeout=30),
        ])
        self.assertEqual(ingest_api.storage.fetch_watermark(self.bronze), "2025-03-01T00:00:00")
        state_path = self.bronze / "_state" / "reviews_watermark.json"
        previous = state_path.read_bytes()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [], "next_page": null}'),
        ]
        ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertEqual(state_path.read_bytes(), previous)

    def test_page_failure_keeps_previous_watermark(self):
        ingest_api.storage.save_watermark(self.bronze, "2025-01-01T00:00:00", "old")
        state_path = self.bronze / "_state" / "reviews_watermark.json"
        previous = state_path.read_bytes()
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [{"posted_at": "2025-02-01T00:00:00"}], "next_page": 2}'),
            response("http://mock/reviews?page=2", b'{}', 500),
        ]
        with self.assertRaises(requests.HTTPError):
            ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertEqual(state_path.read_bytes(), previous)
        self.assertEqual(list((self.bronze / "api_reviews").rglob("*.json")), [])
        self.assertEqual(list((self.bronze / "_staging").iterdir()), [])

    def test_completed_batch_recovers_checkpoint_after_failure(self):
        ingest_api.storage.save_watermark(self.bronze, "2025-01-01T00:00:00", "old")
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [{"posted_at": "2025-02-01T00:00:00"}], "next_page": null}'),
        ]
        with patch("src.ingestion.ingest_api.storage.save_watermark", side_effect=OSError("checkpoint failed")):
            with self.assertRaisesRegex(OSError, "checkpoint failed"):
                ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertEqual(ingest_api.storage.fetch_watermark(self.bronze), "2025-01-01T00:00:00")
        pages = list(self.bronze.glob("api_reviews/ingest_date=*/batch=*/reviews_*_page_*.json"))
        self.assertEqual(len([p for p in pages if not p.name.endswith(".meta.json")]), 1)

        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [], "next_page": null}'),
        ]
        ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertEqual(ingest_api.storage.fetch_watermark(self.bronze), "2025-02-01T00:00:00")
        self.assertEqual(session.get.call_args_list[-1], call(
            "http://mock/reviews", params={"page": 1, "since": "2025-02-01T00:00:00"}, timeout=30
        ))
        self.assertEqual(list(self.bronze.glob("api_reviews/ingest_date=*/batch=*/reviews_*_page_*.json")), pages)

    def test_no_new_data_does_not_create_new_bronze_files(self):
        session = Mock()
        snapshots = [
            response("http://mock/fish", b'{"data": [1]}'),
            response("http://mock/prices", b'{"data": [2]}'),
            response("http://mock/reviews", b'{"data": [{"posted_at": "2025-01-01T00:00:00"}], "next_page": null}'),
        ]
        session.get.side_effect = snapshots
        ingest_api.ingest(session, None, "http://mock", self.bronze)
        before = {p for p in self.bronze.glob("api_*/**/*") if p.is_file()}
        session.get.side_effect = [
            snapshots[0], snapshots[1],
            response("http://mock/reviews", b'{"data": [], "next_page": null}'),
        ]
        ingest_api.ingest(session, None, "http://mock", self.bronze)
        after = {p for p in self.bronze.glob("api_*/**/*") if p.is_file()}
        self.assertEqual(before, after)

    def test_recovery_rejects_modified_published_review_page(self):
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews", b'{"data": [{"posted_at": "2025-02-01T00:00:00"}], "next_page": null}'),
        ]
        with patch("src.ingestion.ingest_api.storage.save_watermark", side_effect=OSError("checkpoint failed")):
            with self.assertRaises(OSError):
                ingest_api.ingest(session, None, "http://mock", self.bronze)
        page = next(p for p in self.bronze.glob("api_reviews/ingest_date=*/batch=*/*.json")
                    if not p.name.endswith(".meta.json"))
        page.write_text("{}")
        with self.assertRaisesRegex(ValueError, "checksum validation"):
            ingest_api.ingest(Mock(), None, "http://mock", self.bronze)
        self.assertIsNone(ingest_api.storage.fetch_watermark(self.bronze))

    def test_legacy_snapshot_is_skipped_and_changed_snapshot_is_landed(self):
        old = self.bronze / "api_fish" / "ingest_date=2024-01-01" / "fish_old.json"
        old.parent.mkdir(parents=True)
        old.write_bytes(b'{"data": [1]}')
        Path(f"{old}.meta.json").write_text(json.dumps({
            "file_checksum_sha256": hashlib.sha256(old.read_bytes()).hexdigest()
        }))
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": [1]}'),
            response("http://mock/prices", b'{"data": [2]}'),
            response("http://mock/reviews", b'{"data": [], "next_page": null}'),
        ]
        ingest_api.ingest(session, None, "http://mock", self.bronze)
        files = [p for p in (self.bronze / "api_fish").glob("**/fish_*.json")
                 if not p.name.endswith(".meta.json")]
        self.assertEqual(files, [old])
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": [3]}'),
            response("http://mock/prices", b'{"data": [2]}'),
            response("http://mock/reviews", b'{"data": [], "next_page": null}'),
        ]
        ingest_api.ingest(session, None, "http://mock", self.bronze)
        files = [p for p in (self.bronze / "api_fish").glob("**/fish_*.json")
                 if not p.name.endswith(".meta.json")]
        self.assertEqual(len(files), 2)

    def test_concurrent_run_is_rejected(self):
        with ingest_api.storage.ingestion_lock(self.bronze):
            with self.assertRaisesRegex(RuntimeError, "Another ingestion is running"):
                ingest_api.ingest(Mock(), None, "http://mock", self.bronze)

    def test_invalid_review_preserves_watermark(self):
        ingest_api.storage.save_watermark(self.bronze, "2025-01-01T00:00:00", "old")
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b'{"data": []}'),
            response("http://mock/prices", b'{"data": []}'),
            response("http://mock/reviews?page=1", b'{"data": [{}], "next_page": null}'),
        ]
        with self.assertRaisesRegex(ValueError, "missing posted_at"):
            ingest_api.ingest(session, None, "http://mock", self.bronze)
        self.assertEqual(ingest_api.storage.fetch_watermark(self.bronze), "2025-01-01T00:00:00")

    def test_invalid_legacy_watermark_is_rejected_before_fetching(self):
        path = self.bronze / "_state" / "reviews_watermark.json"
        path.parent.mkdir(parents=True)
        path.write_text('{"latest_posted_at": "2026-12-30T14:27:03.274193+00:00"}')
        session = Mock()
        with self.assertRaisesRegex(ValueError, "inspect and correct"):
            ingest_api.ingest(session, None, "http://mock", self.bronze)
        session.get.assert_not_called()

    def test_failed_atomic_replace_keeps_old_watermark(self):
        ingest_api.storage.save_watermark(self.bronze, "2025-01-01T00:00:00", "old")
        with patch("src.ingestion.bronze_storage.os.replace", side_effect=OSError("replace failed")):
            with self.assertRaisesRegex(OSError, "replace failed"):
                ingest_api.storage.save_watermark(self.bronze, "2025-02-01T00:00:00", "new")
        self.assertEqual(ingest_api.storage.fetch_watermark(self.bronze), "2025-01-01T00:00:00")
        self.assertEqual(len(list((self.bronze / "_state").iterdir())), 1)


if __name__ == "__main__":
    unittest.main()
