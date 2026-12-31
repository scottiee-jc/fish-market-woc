"""Upload source files unchanged to GCS bronze, with metadata alongside each one.

Usage: python3 src/ingestion/land_bronze.py --bucket BUCKET [source_dir]
"""
import argparse
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

if __package__:
    from . import bronze_storage as storage
else:
    import bronze_storage as storage

# file name -> (bronze source folder, path relative to source_dir)
SOURCES = {
    "fish_market_sales.csv": ("market_sales", "raw/fish_market_sales.csv"),
    "stores.csv": ("stores", "reference/stores.csv"),
    "fish_catalogue.json": ("fish_catalogue", "reference/fish_catalogue.json"),
    "price_list.json": ("price_list", "reference/price_list.json"),
}


def main(source_dir, bucket):
    source_dir = Path(source_dir)

    missing = [name for name, (_, relative_path) in SOURCES.items()
               if not (source_dir / relative_path).is_file()]
    if missing:
        raise FileNotFoundError(f"Missing files, nothing loaded: {', '.join(missing)}")

    batch_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    backend = storage.GCSStorage(bucket)
    for name, (source, relative_path) in SOURCES.items():
        backend.land_file(source, source_dir / relative_path, batch_id, now)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "source_dir", nargs="?", type=Path, default=PROJECT_ROOT / "data",
        help="directory containing raw/ and reference/ (default: project data directory)",
    )
    parser.add_argument("--bucket", required=True, help="GCS bucket name (without gs://)")
    args = parser.parse_args()
    if args.bucket.startswith("gs://") or "/" in args.bucket:
        parser.error("--bucket must be a bucket name without gs:// or a path")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    from google.cloud import storage as gcs
    main(args.source_dir, gcs.Client().bucket(args.bucket))
