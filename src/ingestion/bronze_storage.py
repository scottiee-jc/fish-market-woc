"""Local bronze storage, including recovery of published review batches."""

import fcntl
import hashlib
import json
import logging
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

LOGGER = logging.getLogger(__name__)

def write_response(directory, filename, response, batch_id, now):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / filename
    metadata = {
        "source_url": response.url,
        "file_checksum_sha256": hashlib.sha256(response.content).hexdigest(),
        "ingestion_timestamp": now.isoformat(),
        "batch_id": batch_id,
    }
    path.write_bytes(response.content)
    Path(f"{path}.meta.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    LOGGER.info("Staged %s", path)
    return metadata["file_checksum_sha256"]


@contextmanager
def ingestion_lock(bronze_path):
    state_dir = bronze_path / "_state"
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / "ingest_api.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"Another ingestion is running for {bronze_path}") from exc
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def land_snapshot(bronze_path, staging, source, response, batch_id, now):
    source_dir = bronze_path / f"api_{source}"
    checksum = hashlib.sha256(response.content).hexdigest()
    for path in source_dir.glob("ingest_date=*/**/*.json"):
        if path.name.endswith(".meta.json") or hashlib.sha256(path.read_bytes()).hexdigest() != checksum:
            continue
        metadata_path = Path(f"{path}.meta.json")
        if not metadata_path.is_file():
            raise ValueError(f"Matching snapshot is missing metadata: {path}")
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        if metadata.get("file_checksum_sha256") != checksum:
            raise ValueError(f"Matching snapshot has invalid metadata: {metadata_path}")
        LOGGER.info("Skipping unchanged %s snapshot (matches %s)", source, path)
        return False

    staged = staging / source
    write_response(staged, f"{source}_{batch_id}.json", response, batch_id, now)
    partition = source_dir / f"ingest_date={now:%Y-%m-%d}"
    partition.mkdir(parents=True, exist_ok=True)
    destination = partition / f"batch={batch_id}"
    os.rename(staged, destination)
    LOGGER.info("Landed %s snapshot in %s", source, destination)
    return True


def validate_posted_at(value):
    """Validate the timestamp format compared lexically by the mock API."""
    if not isinstance(value, str):
        raise ValueError(f"Invalid review posted_at: {value!r}")
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%S")
    except ValueError as exc:
        raise ValueError(f"Invalid review posted_at: {value!r}") from exc
    if parsed.strftime("%Y-%m-%dT%H:%M:%S") != value:
        raise ValueError(f"Invalid review posted_at: {value!r}")
    return value


def save_watermark(bronze_path, latest_posted_at, batch_id):
    path = bronze_path / "_state" / "reviews_watermark.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    state = {
        "latest_posted_at": latest_posted_at,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "batch_id": batch_id,
    }
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(state, temporary, indent=2)
        os.replace(temporary_path, path)
        LOGGER.info("Updated review watermark to %s (%s)", latest_posted_at, path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def fetch_watermark(bronze_path):
    path = bronze_path / "_state" / "reviews_watermark.json"
    if not path.exists():
        return None
    state = json.loads(path.read_text(encoding="utf-8"))
    try:
        return validate_posted_at(state["latest_posted_at"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"Invalid review watermark in {path}; inspect and correct it before running") from exc


def recover_reviews_checkpoint(bronze_path, watermark):
    """Recover a published batch if the process stopped before updating its watermark."""
    pending = []
    for path in (bronze_path / "api_reviews").glob("ingest_date=*/batch=*/.manifest"):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        start = manifest["starting_watermark"]
        end = validate_posted_at(manifest["latest_posted_at"])
        if start is not None:
            validate_posted_at(start)
        if watermark is not None and end <= watermark:
            continue
        if start != watermark or (start is not None and end <= start):
            raise ValueError(f"Review batch conflicts with checkpoint: {path}")
        pending.append((path, manifest))

    if len(pending) > 1:
        raise ValueError("Multiple published review batches need checkpoint recovery")
    if not pending:
        return watermark

    path, manifest = pending[0]
    files = manifest["files"]
    if not isinstance(files, list) or not files:
        raise ValueError(f"Review batch has no recorded pages: {path}")
    for item in files:
        name = item["name"]
        if not isinstance(name, str) or Path(name).name != name or not name.endswith(".json"):
            raise ValueError(f"Invalid review page name in {path}")
        page_path = path.parent / name
        metadata_path = Path(f"{page_path}.meta.json")
        if not page_path.is_file() or not metadata_path.is_file():
            raise ValueError(f"Published review page or metadata is missing: {page_path}")
        checksum = hashlib.sha256(page_path.read_bytes()).hexdigest()
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        if checksum != item["checksum"] or metadata.get("file_checksum_sha256") != checksum:
            raise ValueError(f"Published review page failed checksum validation: {page_path}")
    LOGGER.warning("Recovering review checkpoint from %s", path)
    save_watermark(bronze_path, manifest["latest_posted_at"], manifest["batch_id"])
    return manifest["latest_posted_at"]


def publish_reviews(bronze_path, staging, batch_id, now, starting_watermark, latest_posted_at, files):
    """Publish a complete batch; its manifest allows checkpoint recovery."""
    staged = staging / "reviews"
    manifest = {
        "batch_id": batch_id,
        "starting_watermark": starting_watermark,
        "latest_posted_at": latest_posted_at,
        "files": files,
    }
    (staged / ".manifest").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    partition = bronze_path / "api_reviews" / f"ingest_date={now:%Y-%m-%d}"
    partition.mkdir(parents=True, exist_ok=True)
    destination = partition / f"batch={batch_id}"
    os.rename(staged, destination)
    LOGGER.info("Published review batch in %s", destination)
    save_watermark(bronze_path, latest_posted_at, batch_id)
