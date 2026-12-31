import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

from src.ingestion.bronze_storage import GCSStorage
from src.ingestion.land_bronze import PROJECT_ROOT, SOURCES, main

SCRIPT = PROJECT_ROOT / "src" / "ingestion" / "land_bronze.py"


class FakeBucket:
    name = "test-bucket"

    def __init__(self):
        self.objects = {}
        self.fail_key = None

    def blob(self, name):
        return FakeBlob(self, name)

    def list_blobs(self, prefix):
        return [self.blob(name) for name in sorted(self.objects) if name.startswith(prefix)]


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket = bucket
        self.name = name

    def exists(self):
        return self.name in self.bucket.objects

    def download_as_bytes(self):
        return self.bucket.objects[self.name][0]

    def upload_from_string(self, content, content_type=None, if_generation_match=None):
        if self.bucket.fail_key and self.bucket.fail_key in self.name:
            raise OSError("upload failed")
        if if_generation_match == 0 and self.exists():
            raise ValueError("object already exists")
        if isinstance(content, str):
            content = content.encode()
        self.bucket.objects[self.name] = (content, content_type)


class LandBronzeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source_dir = self.root / "input"
        self.bucket = FakeBucket()
        for name, (_, relative_path) in SOURCES.items():
            path = self.source_dir / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(f"{name}\n".encode())

    def test_uploads_exact_bytes_metadata_and_skips_second_run(self):
        main(self.source_dir, self.bucket)
        original = dict(self.bucket.objects)
        self.assertEqual(len(original), len(SOURCES) * 2)
        for name, (source, relative_path) in SOURCES.items():
            key = next(k for k in original if k.startswith(f"{source}/") and k.endswith(f"/{name}"))
            content, content_type = original[key]
            self.assertEqual(content, (self.source_dir / relative_path).read_bytes())
            self.assertEqual(content_type, "text/csv" if name.endswith(".csv") else "application/json")
            metadata = json.loads(original[key + ".meta.json"][0])
            self.assertEqual(metadata["source_file_name"], name)
            self.assertEqual(metadata["file_checksum_sha256"], hashlib.sha256(content).hexdigest())
            self.assertIn("batch_id", metadata)
            self.assertIn("ingestion_timestamp", metadata)
        with self.assertLogs("src.ingestion.bronze_storage", level="INFO") as logs:
            main(self.source_dir, self.bucket)
        self.assertEqual(self.bucket.objects, original)
        self.assertEqual(sum("already loaded" in line for line in logs.output), len(SOURCES))
        self.assertFalse((self.root / "bronze").exists())

    def test_changed_file_is_uploaded_without_overwriting(self):
        main(self.source_dir, self.bucket)
        old_key = next(k for k in self.bucket.objects if k.endswith("/fish_market_sales.csv"))
        old_content = self.bucket.objects[old_key]
        (self.source_dir / "raw/fish_market_sales.csv").write_bytes(b"changed")
        main(self.source_dir, self.bucket)
        self.assertEqual(self.bucket.objects[old_key], old_content)
        sales = [k for k in self.bucket.objects if k.startswith("market_sales/") and k.endswith(".csv")]
        self.assertEqual(len(sales), 2)
        self.assertIn(b"changed", [self.bucket.objects[k][0] for k in sales])
        self.assertEqual(len(self.bucket.objects), len(SOURCES) * 2 + 2)

    def test_metadata_from_older_partition_skips_matching_file(self):
        name = "fish_market_sales.csv"
        content = (self.source_dir / "raw" / name).read_bytes()
        key = f"market_sales/ingest_date=2000-01-01/{name}"
        self.bucket.blob(key).upload_from_string(content)
        self.bucket.blob(key + ".meta.json").upload_from_string(json.dumps({
            "file_checksum_sha256": hashlib.sha256(content).hexdigest()
        }))
        main(self.source_dir, self.bucket)
        self.assertEqual([k for k in self.bucket.objects if k.startswith("market_sales/")
                          and not k.endswith(".meta.json")], [key])

    def test_missing_source_prevents_any_upload(self):
        (self.source_dir / "reference/price_list.json").unlink()
        with self.assertRaisesRegex(FileNotFoundError, "price_list.json"):
            main(self.source_dir, self.bucket)
        self.assertEqual(self.bucket.objects, {})

    def test_missing_matching_payload_is_reported(self):
        name = "fish_market_sales.csv"
        content = (self.source_dir / "raw" / name).read_bytes()
        key = f"market_sales/ingest_date=2000-01-01/{name}.meta.json"
        self.bucket.blob(key).upload_from_string(json.dumps({
            "file_checksum_sha256": hashlib.sha256(content).hexdigest()
        }))
        with self.assertRaisesRegex(ValueError, "File payload is missing"):
            main(self.source_dir, self.bucket)

    def test_metadata_failure_is_visible_and_leaves_payload(self):
        self.bucket.fail_key = ".meta.json"
        with self.assertRaisesRegex(OSError, "upload failed"):
            main(self.source_dir, self.bucket)
        self.assertEqual(len(self.bucket.objects), 1)
        self.assertTrue(next(iter(self.bucket.objects)).endswith("fish_market_sales.csv"))

    def test_cli_requires_bucket_and_rejects_gs_url(self):
        for args in ([], ["--bucket", "gs://test-bucket"]):
            result = subprocess.run(
                [sys.executable, str(SCRIPT), *args],
                cwd=self.root, text=True, capture_output=True,
            )
            self.assertEqual(result.returncode, 2)
            self.assertIn("--bucket", result.stderr)

    def test_api_snapshot_deduplication_uses_same_storage_helper(self):
        response = Mock(content=b'{"data":[]}', url="http://mock/fish")
        storage = GCSStorage(self.bucket)
        now = datetime.now(timezone.utc)
        self.assertTrue(storage.land_snapshot("fish", response, "first", now))
        self.assertFalse(storage.land_snapshot("fish", response, "second", now))
        self.assertEqual(len(self.bucket.objects), 2)
        data_key = next(k for k in self.bucket.objects if not k.endswith(".meta.json"))
        del self.bucket.objects[data_key]
        with self.assertRaisesRegex(ValueError, "Snapshot payload is missing"):
            storage.land_snapshot("fish", response, "third", now)


if __name__ == "__main__":
    unittest.main()
