import os
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from src.ingestion.land_bronze import PROJECT_ROOT, SOURCES

SCRIPT = PROJECT_ROOT / "src" / "ingestion" / "land_bronze.py"


class LandBronzeTests(unittest.TestCase):
    def test_existing_file_in_old_partition_is_skipped_and_metadata_recovered(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source_dir = root / "input"
            bronze = root / "bronze"
            for name, (source, relative_path) in SOURCES.items():
                path = source_dir / relative_path
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(name)
                old = bronze / source / "ingest_date=2000-01-01" / name
                old.parent.mkdir(parents=True, exist_ok=True)
                old.write_text(name)
            result = subprocess.run(
                [sys.executable, str(SCRIPT), str(source_dir)],
                env=dict(os.environ, BRONZE_PATH=str(bronze)),
                text=True, capture_output=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.count("already loaded"), len(SOURCES))
            for name, (source, _) in SOURCES.items():
                self.assertEqual(len(list((bronze / source).glob(f"ingest_date=*/{name}"))), 1)
                metadata = bronze / source / "ingest_date=2000-01-01" / f"{name}.meta.json"
                self.assertEqual(json.loads(metadata.read_text())["source_file_name"], name)

    def test_no_arguments_uses_project_data_even_from_another_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            bronze = Path(directory) / "bronze"
            env = dict(os.environ, BRONZE_PATH=str(bronze))
            command = [sys.executable, str(SCRIPT)]
            result = subprocess.run(command, cwd=directory, env=env, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            for name, (source, relative_path) in SOURCES.items():
                landed = list((bronze / source).glob(f"ingest_date=*/{name}"))
                self.assertEqual(len(landed), 1)
                self.assertEqual(landed[0].read_bytes(), (PROJECT_ROOT / "data" / relative_path).read_bytes())
                self.assertTrue(Path(f"{landed[0]}.meta.json").is_file())
            repeated = subprocess.run(command, cwd=directory, env=env, text=True, capture_output=True)
            self.assertEqual(repeated.returncode, 0, repeated.stderr)
            self.assertEqual(repeated.stdout.count("already loaded"), len(SOURCES))

    def test_explicit_source_directory_is_respected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source_dir = root / "input"
            for name, (_, relative_path) in SOURCES.items():
                path = source_dir / relative_path
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(name)
            bronze = root / "bronze"
            result = subprocess.run(
                [sys.executable, str(SCRIPT), str(source_dir)],
                env=dict(os.environ, BRONZE_PATH=str(bronze)),
                text=True, capture_output=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            for name, (source, _) in SOURCES.items():
                landed = list((bronze / source).glob(f"ingest_date=*/{name}"))
                self.assertEqual(len(landed), 1)
                self.assertEqual(landed[0].read_text(), name)


if __name__ == "__main__":
    unittest.main()
