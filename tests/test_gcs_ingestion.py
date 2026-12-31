import hashlib
import json
import threading
import unittest
from http.server import ThreadingHTTPServer
from unittest.mock import Mock, call, patch

import requests
from google.api_core.exceptions import NotFound, PreconditionFailed

from scripts import mock_api
from src.ingestion import ingest_api
from src.ingestion.bronze_storage import GCSStorage


def response(url, data, status=200):
    result = requests.Response()
    result.status_code = status
    result.url = url
    result._content = data if isinstance(data, bytes) else json.dumps(data).encode()
    return result


class FakeBucket:
    name = "test-bucket"

    def __init__(self):
        self.objects = {}
        self.next_generation = 1
        self.fail_key = None

    def blob(self, name):
        return FakeBlob(self, name)

    def list_blobs(self, prefix):
        return [self.blob(name) for name in sorted(self.objects) if name.startswith(prefix)]


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket = bucket
        self.name = name
        self.generation = None

    def upload_from_string(self, data, content_type=None, if_generation_match=None):
        if self.bucket.fail_key and self.bucket.fail_key in self.name:
            raise OSError("simulated GCS failure")
        previous = self.bucket.objects.get(self.name)
        actual = previous[1] if previous else 0
        if if_generation_match is not None and if_generation_match != actual:
            raise PreconditionFailed("generation mismatch")
        content = data.encode() if isinstance(data, str) else data
        self.generation = self.bucket.next_generation
        self.bucket.next_generation += 1
        self.bucket.objects[self.name] = (content, self.generation)

    def exists(self):
        return self.name in self.bucket.objects

    def reload(self):
        if self.name not in self.bucket.objects:
            raise NotFound(self.name)
        self.generation = self.bucket.objects[self.name][1]

    def download_as_bytes(self, if_generation_match=None):
        self.reload()
        if if_generation_match is not None and if_generation_match != self.generation:
            raise PreconditionFailed("generation mismatch")
        return self.bucket.objects[self.name][0]


class GCSIngestionTests(unittest.TestCase):
    def setUp(self):
        self.bucket = FakeBucket()

    def session(self, reviews):
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", {"data": ["cod"]}),
            response("http://mock/prices", {"data": [10]}),
            *reviews,
        ]
        return session

    def data_keys(self, source):
        return sorted(k for k in self.bucket.objects
                      if k.startswith(f"bronze/api_{source}/") and k.endswith(".json")
                      and not k.endswith(".meta.json"))

    def test_pagination_exact_responses_metadata_and_checkpoint(self):
        bodies = [
            b'{"data": [{"fish": "cod"}]}\n',
            b'{"data": []}',
            b'{"page": 1, "next_page": 2, "data": [{"posted_at": "2025-03-01T00:00:00"}]}',
            b'{"page": 2, "next_page": null, "data": [{"posted_at": "2025-02-01T00:00:00"}]}',
        ]
        self.bucket.blob("bronze/_state/reviews_watermark.json").upload_from_string(
            '{"latest_posted_at": "2025-01-01T00:00:00"}', if_generation_match=0
        )
        session = Mock()
        session.get.side_effect = [response(f"http://mock/{name}", body)
                                   for name, body in zip(("fish", "prices", "reviews?page=1",
                                                          "reviews?page=2"), bodies)]
        batch_id = ingest_api.ingest(session, self.bucket, "http://mock/")
        keys = self.data_keys("fish") + self.data_keys("prices") + self.data_keys("reviews")
        self.assertCountEqual([self.bucket.objects[k][0] for k in keys], bodies)
        for key in keys:
            metadata = json.loads(self.bucket.objects[key + ".meta.json"][0])
            self.assertEqual(metadata["file_checksum_sha256"],
                             hashlib.sha256(self.bucket.objects[key][0]).hexdigest())
            self.assertEqual(metadata["batch_id"], batch_id)
            self.assertTrue(metadata["source_url"].startswith("http://mock/"))
            self.assertIn("ingestion_timestamp", metadata)
        self.assertEqual(GCSStorage(self.bucket).fetch_watermark(), "2025-03-01T00:00:00")
        self.assertEqual(session.get.call_args_list[-2:], [
            call("http://mock/reviews", params={"page": 1, "since": "2025-01-01T00:00:00"}, timeout=30),
            call("http://mock/reviews", params={"page": 2, "since": "2025-01-01T00:00:00"}, timeout=30),
        ])
        self.assertFalse(any(key.endswith("/.manifest") for key in self.bucket.objects))

    @patch.object(ingest_api.fetch_json.retry, "sleep")
    def test_reports_counts_retries_duration_and_skipped_snapshots(self, sleep):
        session = self.session([
            response("http://mock/reviews", {"data": [{"posted_at": "2025-01-01T00:00:00"}], "next_page": 2}),
            response("http://mock/reviews", {"data": [{"posted_at": "2025-01-02T00:00:00"}], "next_page": None}),
        ])
        responses = session.get.side_effect
        session.get.side_effect = [response("http://mock/fish", {}, 503),
                                   response("http://mock/fish", {}, 503), *responses]
        with patch("src.ingestion.ingest_api.monotonic", side_effect=[10, 12.5]):
            first = ingest_api.ingest(session, self.bucket, "http://mock")
        report = json.loads(self.bucket.objects[f"bronze/_reports/{first}.json"][0])
        self.assertEqual((report["batch_id"], report["retries"], report["duration_seconds"]), (first, 2, 2.5))
        self.assertEqual(report["sources"], {
            "fish": {"records_received": 1, "records_landed": 1},
            "prices": {"records_received": 1, "records_landed": 1},
            "reviews": {"records_received": 2, "records_landed": 2},
        })
        self.assertEqual(sleep.call_count, 2)
        original_keys = set(self.data_keys("fish") + self.data_keys("prices") + self.data_keys("reviews"))
        state = self.bucket.objects["bronze/_state/reviews_watermark.json"]
        second_session = self.session([response("http://mock/reviews", {"data": [], "next_page": None})])
        second = ingest_api.ingest(second_session, self.bucket, "http://mock")
        self.assertEqual(second_session.get.call_args.kwargs["params"]["since"], "2025-01-02T00:00:00")
        self.assertEqual(state, self.bucket.objects["bronze/_state/reviews_watermark.json"])
        self.assertEqual(original_keys, set(self.data_keys("fish") + self.data_keys("prices") + self.data_keys("reviews")))
        report = json.loads(self.bucket.objects[f"bronze/_reports/{second}.json"][0])
        self.assertEqual(report["sources"]["fish"], {"records_received": 1, "records_landed": 0})
        self.assertEqual(report["sources"]["reviews"], {"records_received": 0, "records_landed": 0})

    def test_prior_snapshot_sidecar_is_used_and_changed_snapshot_is_landed(self):
        key = "bronze/api_fish/ingest_date=2024-01-01/batch=old/fish_old.json"
        body = json.dumps({"data": ["cod"]}).encode()
        self.bucket.blob(key).upload_from_string(body)
        self.bucket.blob(key + ".meta.json").upload_from_string(json.dumps({
            "file_checksum_sha256": hashlib.sha256(body).hexdigest()
        }))
        self.bucket.blob(key.rsplit("/", 1)[0] + "/.manifest").upload_from_string("{}")
        ingest_api.ingest(self.session([response("http://mock/reviews", {"data": [], "next_page": None})]),
                          self.bucket, "http://mock")
        self.assertEqual(self.data_keys("fish"), [key])
        session = self.session([response("http://mock/reviews", {"data": [], "next_page": None})])
        session.get.side_effect = [response("http://mock/fish", {"data": ["haddock"]}),
                                   response("http://mock/prices", {"data": [10]}),
                                   response("http://mock/reviews", {"data": [], "next_page": None})]
        ingest_api.ingest(session, self.bucket, "http://mock")
        self.assertEqual(len(self.data_keys("fish")), 2)

    def test_missing_snapshot_payload_is_not_silently_skipped(self):
        key = "bronze/api_fish/ingest_date=2024-01-01/batch=old/fish_old.json.meta.json"
        checksum = hashlib.sha256(json.dumps({"data": ["cod"]}).encode()).hexdigest()
        self.bucket.blob(key).upload_from_string(json.dumps({"file_checksum_sha256": checksum}))
        with self.assertRaisesRegex(ValueError, "Snapshot payload is missing"):
            ingest_api.ingest(self.session([]), self.bucket, "http://mock")

    def test_upload_failure_leaves_partial_page_and_retry_can_duplicate(self):
        reviews = [
            response("http://mock/reviews", {"data": [{"posted_at": "2025-01-01T00:00:00"}], "next_page": 2}),
            response("http://mock/reviews", {"data": [{"posted_at": "2025-01-02T00:00:00"}], "next_page": None}),
        ]
        self.bucket.fail_key = "_page_2.json"
        with self.assertRaisesRegex(OSError, "simulated GCS failure"):
            ingest_api.ingest(self.session(reviews), self.bucket, "http://mock")
        self.assertNotIn("bronze/_state/reviews_watermark.json", self.bucket.objects)
        self.assertEqual(len(self.data_keys("reviews")), 1)
        self.assertFalse(any(k.startswith("bronze/_reports/") for k in self.bucket.objects))
        self.bucket.fail_key = None
        ingest_api.ingest(self.session(reviews), self.bucket, "http://mock")
        keys = self.data_keys("reviews")
        self.assertEqual(len(keys), 3)
        self.assertEqual(sum(self.bucket.objects[k][0] == reviews[0].content for k in keys), 2)

    def test_checkpoint_failure_can_duplicate_on_retry(self):
        reviews = [response("http://mock/reviews",
                            {"data": [{"posted_at": "2025-01-01T00:00:00"}], "next_page": None})]
        self.bucket.fail_key = "_state/reviews_watermark.json"
        with self.assertRaisesRegex(OSError, "simulated GCS failure"):
            ingest_api.ingest(self.session(reviews), self.bucket, "http://mock")
        self.assertNotIn("bronze/_state/reviews_watermark.json", self.bucket.objects)
        self.assertEqual(len(self.data_keys("reviews")), 1)
        self.bucket.fail_key = None
        session = self.session(reviews)
        ingest_api.ingest(session, self.bucket, "http://mock")
        self.assertNotIn("since", session.get.call_args.kwargs["params"])
        self.assertEqual(len(self.data_keys("reviews")), 2)

    def test_remote_checkpoint_generation_is_checked(self):
        cloud = GCSStorage(self.bucket)
        self.assertIsNone(cloud.fetch_watermark())
        self.bucket.blob("bronze/_state/reviews_watermark.json").upload_from_string(
            '{"latest_posted_at": "2025-02-01T00:00:00"}', if_generation_match=0
        )
        with self.assertRaises(PreconditionFailed):
            cloud.publish_reviews([], "batch", None, "2025-01-01T00:00:00")
        self.assertEqual(GCSStorage(self.bucket).fetch_watermark(), "2025-02-01T00:00:00")

    def test_report_upload_failure_is_visible_after_checkpoint(self):
        self.bucket.fail_key = "_reports/"
        session = self.session([response("http://mock/reviews",
                                         {"data": [{"posted_at": "2025-01-01T00:00:00"}], "next_page": None})])
        with self.assertRaisesRegex(OSError, "simulated GCS failure"):
            ingest_api.ingest(session, self.bucket, "http://mock")
        self.assertEqual(GCSStorage(self.bucket).fetch_watermark(), "2025-01-01T00:00:00")

    def test_invalid_or_failed_review_page_preserves_watermark(self):
        for page, exception, message in [
            (response("http://mock/reviews", {}, 500), requests.HTTPError, None),
            (response("http://mock/reviews", {"data": [{}], "next_page": None}), ValueError, "missing posted_at"),
            (response("http://mock/reviews", {"data": [], "next_page": 1}), ValueError, "repeated reviews page"),
        ]:
            with self.subTest(message=message):
                session = self.session([page])
                with self.assertRaises(exception):
                    ingest_api.ingest(session, self.bucket, "http://mock")
                self.assertIsNone(GCSStorage(self.bucket).fetch_watermark())
                self.assertEqual(self.data_keys("reviews"), [])

    def test_invalid_watermark_is_rejected_before_fetching(self):
        self.bucket.blob("bronze/_state/reviews_watermark.json").upload_from_string(
            '{"latest_posted_at": "2026-12-30T14:27:03.274193+00:00"}'
        )
        session = Mock()
        with self.assertRaisesRegex(ValueError, "Invalid GCS review watermark"):
            ingest_api.ingest(session, self.bucket, "http://mock")
        session.get.assert_not_called()

    def test_later_page_failure_preserves_existing_watermark_and_uploads_no_reviews(self):
        state_key = "bronze/_state/reviews_watermark.json"
        self.bucket.blob(state_key).upload_from_string(
            '{"latest_posted_at": "2025-01-01T00:00:00"}'
        )
        original = self.bucket.objects[state_key]
        session = self.session([
            response("http://mock/reviews",
                     {"data": [{"posted_at": "2025-02-01T00:00:00"}], "next_page": 2}),
            response("http://mock/reviews", {}, 500),
        ])
        with self.assertRaises(requests.HTTPError):
            ingest_api.ingest(session, self.bucket, "http://mock")
        self.assertEqual(self.bucket.objects[state_key], original)
        self.assertEqual(self.data_keys("reviews"), [])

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
                    first = ingest_api.ingest(session, self.bucket, url)
                with patch.object(mock_api, "AS_OF", "2025-12-31"):
                    second = ingest_api.ingest(session, self.bucket, url)
                    third = ingest_api.ingest(session, self.bucket, url)
            reports = [json.loads(self.bucket.objects[f"bronze/_reports/{batch}.json"][0])
                       for batch in (first, second, third)]
            counts = [report["sources"]["reviews"]["records_landed"] for report in reports]
            self.assertGreater(counts[0], 0)
            self.assertGreater(counts[1], 0)
            self.assertEqual(counts[2], 0)
            ids = [record["review_id"] for key in self.data_keys("reviews")
                   for record in json.loads(self.bucket.objects[key][0])["data"]]
            self.assertCountEqual(ids, [review["review_id"] for review in mock_api.REVIEWS])
        finally:
            server.shutdown()
            thread.join()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
