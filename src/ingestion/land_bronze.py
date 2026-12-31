"""Copy source files into bronze unchanged, with a metadata file beside each one.

Usage: python3 src/ingestion/land_bronze.py [source_dir]
"""
import argparse
import hashlib
import json
import os
import shutil
import sys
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


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(source_dir):
    source_dir = Path(source_dir)
    bronze = Path(os.environ.get("BRONZE_PATH", PROJECT_ROOT / "data" / "bronze"))

    missing = [name for name, (_, relative_path) in SOURCES.items()
               if not (source_dir / relative_path).is_file()]
    if missing:
        sys.exit(f"Missing files, nothing loaded: {', '.join(missing)}")

    batch_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    for name, (source, relative_path) in SOURCES.items():
        folder = bronze / source / f"ingest_date={now:%Y-%m-%d}"

        source_path = source_dir / relative_path
        original = sha256(source_path)

        already_loaded = False
        for existing in (bronze / source).glob("ingest_date=*/*"):
            if existing.is_file() and not existing.name.endswith(".meta.json") and sha256(existing) == original:
                metadata_path = Path(f"{existing}.meta.json")
                if not metadata_path.exists():
                    metadata = {
                        "source_file_name": name,
                        "file_checksum_sha256": original,
                        "ingestion_timestamp": now.isoformat(),
                        "batch_id": batch_id,
                    }
                    metadata_path.write_text(json.dumps(metadata, indent=2))
                else:
                    metadata = json.loads(metadata_path.read_text())
                    if metadata.get("file_checksum_sha256") != original:
                        raise ValueError(f"Matching file has invalid metadata: {metadata_path}")
                already_loaded = True
                break
        if already_loaded:
            print(f"{name} -> already loaded (checksum {original[:12]}...)")
            continue

        folder.mkdir(parents=True, exist_ok=True)
        target = folder / name
        if target.exists():  # never overwrite an earlier load
            target = folder / f"{target.stem}_{now:%H%M%S}_{batch_id[:8]}{target.suffix}"

        shutil.copyfile(source_path, target)
        if sha256(target) != original:
            sys.exit(f"Checksum mismatch after copying {name}")

        metadata = {
            "source_file_name": name,
            "file_checksum_sha256": original,
            "ingestion_timestamp": now.isoformat(),
            "batch_id": batch_id,
        }
        Path(f"{target}.meta.json").write_text(json.dumps(metadata, indent=2))
        print(f"{name} -> {target}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "source_dir", nargs="?", type=Path, default=PROJECT_ROOT / "data",
        help="directory containing raw/ and reference/ (default: project data directory)",
    )
    args = parser.parse_args()
    main(args.source_dir)
