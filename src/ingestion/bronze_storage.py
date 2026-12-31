"""Store bronze files, API responses and metadata in GCS."""

import hashlib
import json
import logging
import mimetypes
from datetime import datetime, timezone

from google.api_core.exceptions import NotFound

LOGGER = logging.getLogger(__name__)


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


class GCSStorage:

    def __init__(self, bucket):
        self.bucket = bucket
        self.watermark_generation = 0

    def _put(self, key, content, generation=0, content_type="application/json"):
        self.bucket.blob(key).upload_from_string(
            content, content_type=content_type, if_generation_match=generation
        )

    def _has_checksum(self, prefix, checksum, label):
        for blob in self.bucket.list_blobs(prefix=prefix):
            if blob.name.endswith(".meta.json"):
                metadata = json.loads(blob.download_as_bytes())
                if metadata["file_checksum_sha256"] == checksum:
                    if not self.bucket.blob(blob.name[:-len(".meta.json")]).exists():
                        raise ValueError(f"{label} payload is missing for gs://{self.bucket.name}/{blob.name}")
                    return True
        return False

    def land_file(self, source, path, batch_id, now):
        content = path.read_bytes()
        checksum = hashlib.sha256(content).hexdigest()
        if self._has_checksum(f"{source}/", checksum, "File"):
            LOGGER.info("%s -> already loaded (checksum %s)", path.name, checksum[:12])
            return False

        prefix = f"{source}/ingest_date={now:%Y-%m-%d}"
        key = f"{prefix}/{path.name}"
        if self.bucket.blob(key).exists():
            key = f"{prefix}/{path.stem}_{batch_id}{path.suffix}"
        metadata = {
            "source_file_name": path.name,
            "file_checksum_sha256": checksum,
            "ingestion_timestamp": now.isoformat(),
            "batch_id": batch_id,
        }
        content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        self._put(key, content, content_type=content_type)
        self._put(f"{key}.meta.json", json.dumps(metadata, indent=2))
        LOGGER.info("%s -> gs://%s/%s", path.name, self.bucket.name, key)
        return True

    def _upload_response(self, source, filename, response, batch_id, now):
        prefix = f"api_{source}/ingest_date={now:%Y-%m-%d}/batch={batch_id}"
        key = f"{prefix}/{filename}"
        metadata = {
            "source_url": response.url,
            "file_checksum_sha256": hashlib.sha256(response.content).hexdigest(),
            "ingestion_timestamp": now.isoformat(),
            "batch_id": batch_id,
        }
        self._put(key, response.content)
        self._put(f"{key}.meta.json", json.dumps(metadata, indent=2))
        LOGGER.info("Landed gs://%s/%s", self.bucket.name, key)

    def land_snapshot(self, source, response, batch_id, now):
        checksum = hashlib.sha256(response.content).hexdigest()
        if self._has_checksum(f"api_{source}/", checksum, "Snapshot"):
            LOGGER.info("Skipping unchanged %s snapshot", source)
            return False
        self._upload_response(source, f"{source}_{batch_id}.json", response, batch_id, now)
        return True

    def fetch_watermark(self):
        blob = self.bucket.blob(f"_state/reviews_watermark.json")
        try:
            blob.reload()
        except NotFound:
            self.watermark_generation = 0
            return None
        self.watermark_generation = int(blob.generation)
        state = json.loads(blob.download_as_bytes(if_generation_match=self.watermark_generation))
        try:
            return validate_posted_at(state["latest_posted_at"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Invalid GCS review watermark: gs://{self.bucket.name}/{blob.name}") from exc

    def publish_reviews(self, responses, batch_id, now, latest_posted_at):
        for page, response in responses:
            self._upload_response(
                "reviews", f"reviews_{batch_id}_page_{page}.json", response, batch_id, now
            )
        state = {
            "latest_posted_at": latest_posted_at,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "batch_id": batch_id,
        }
        self._put(
            f"_state/reviews_watermark.json",
            json.dumps(state, indent=2),
            generation=self.watermark_generation,
        )
        LOGGER.info("Updated review watermark to %s", latest_posted_at)

    def write_report(self, batch_id, report):
        key = f"_reports/{batch_id}.json"
        self._put(key, json.dumps(report, indent=2))
        LOGGER.info("Run report: gs://%s/%s", self.bucket.name, key)
