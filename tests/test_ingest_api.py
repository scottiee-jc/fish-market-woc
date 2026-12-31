import unittest
from unittest.mock import Mock, patch

import requests

from src.ingestion import ingest_api


def response(url, body, status=200):
    result = requests.Response()
    result.status_code = status
    result.url = url
    result._content = body
    return result


class IngestApiTests(unittest.TestCase):
    @patch.object(ingest_api.fetch_json.retry, "sleep")
    def test_503_retries_exponentially_then_succeeds(self, sleep):
        session = Mock()
        session.get.side_effect = [
            response("http://mock/fish", b"{}", 503),
            response("http://mock/fish", b"{}", 503),
            response("http://mock/fish", b'{"data": []}'),
        ]
        metrics = {"retries": 0}
        with self.assertLogs(ingest_api.LOGGER, level="WARNING") as logs:
            ingest_api.fetch_json(session, "http://mock/fish", metrics=metrics)
        self.assertEqual([float(c.args[0]) for c in sleep.call_args_list], [1, 2])
        self.assertEqual(len(logs.output), 2)
        self.assertEqual(metrics["retries"], 2)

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

    def test_invalid_response_is_rejected(self):
        session = Mock()
        session.get.return_value = response("http://mock/fish", b'{"data": {}}')
        with self.assertRaisesRegex(ValueError, "Unexpected JSON"):
            ingest_api.fetch_json(session, "http://mock/fish")

    def test_bucket_is_required(self):
        with self.assertRaisesRegex(ValueError, "bucket is required"):
            ingest_api.ingest(Mock(), None, "http://mock")
        with patch("sys.argv", ["ingest_api.py"]), patch("sys.stderr"):
            with self.assertRaises(SystemExit) as exc:
                ingest_api.main()
        self.assertEqual(exc.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
