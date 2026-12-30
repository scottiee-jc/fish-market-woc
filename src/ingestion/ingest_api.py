"""Land raw mock API responses and metadata locally."""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

LOGGER = logging.getLogger(__name__)
MAX_ATTEMPTS = 5
REQUEST_TIMEOUT = 30


def is_http_503(exc):
    return (
        isinstance(exc, requests.HTTPError)
        and exc.response is not None
        and exc.response.status_code == 503
    )


@retry(
    retry=retry_if_exception(is_http_503),
    stop=stop_after_attempt(MAX_ATTEMPTS),
    wait=wait_exponential(multiplier=1, min=1, max=10),
    before_sleep=before_sleep_log(LOGGER, logging.WARNING),
    reraise=True,
)
def fetch_json(session, url, params=None):
    response = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    payload = response.json()

    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise ValueError(f"Unexpected JSON response from {response.url}")

    return response, payload


def upload_response(bucket, bronze_path, source, filename, response, batch_id, now):
    """Save original response bytes and metadata locally."""
    relative_path = Path(f"api_{source}") / f"ingest_date={now:%Y-%m-%d}" / filename
    # key = f"bronze/{relative_path.as_posix()}" // added for gcs upload
    metadata = {
        "source_url": response.url,
        "file_checksum_sha256": hashlib.sha256(response.content).hexdigest(),
        "ingestion_timestamp": now.isoformat(),
        "batch_id": batch_id,
    }
    metadata_json = json.dumps(metadata, indent=2)
    local_path = bronze_path / relative_path
    local_path.parent.mkdir(parents=True, exist_ok=True)
    local_path.write_bytes(response.content)
    Path(f"{local_path}.meta.json").write_text(metadata_json, encoding="utf-8")
    LOGGER.info("Landed %s", local_path)

    # bucket.blob(key).upload_from_string(response.content, content_type="application/json")
    # bucket.blob(f"{key}.meta.json").upload_from_string(
    #     metadata_json, content_type="application/json"
    # )
    # LOGGER.info("Landed gs://%s/%s", bucket.name, key)

def validate_posted_at(value):
    """Validate the timestamp format used for comparisons by the mock API."""
    if not isinstance(value, str):
        raise ValueError(f"Invalid review posted_at: {value!r}")
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%S")
    except ValueError as exc:
        raise ValueError(f"Invalid review posted_at: {value!r}") from exc
    if parsed.strftime("%Y-%m-%dT%H:%M:%S") != value:
        raise ValueError(f"Invalid review posted_at: {value!r}")
    return value


def save_watermark(bronze_path: Path, latest_posted_at: str, batch_id: str) -> None:
    """Persist the updated watermark only AFTER all pages have landed safely."""
    watermark_path = bronze_path / "_state" / "reviews_watermark.json"
    watermark_path.parent.mkdir(parents=True, exist_ok=True)
    state = {
        "latest_posted_at": latest_posted_at,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "batch_id": batch_id,
    }
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=watermark_path.parent, delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(state, temporary, indent=2)
        os.replace(temporary_path, watermark_path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
    LOGGER.info("[LOCAL] Updated watermark -> %s (%s)", latest_posted_at, watermark_path)


def fetch_watermark(bronze_path: Path):
    """Retrieve the latest watermark from local storage."""
    watermark_path = bronze_path / "_state" / "reviews_watermark.json"
    if not watermark_path.exists():
        return None
    state = json.loads(watermark_path.read_text(encoding="utf-8"))
    try:
        return validate_posted_at(state["latest_posted_at"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(
            f"Invalid review watermark in {watermark_path}; inspect and correct it before running"
        ) from exc


def ingest(session, bucket, api_url, bronze_path=None):
    batch_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    api_url = api_url.rstrip("/")
    if bronze_path is None:
        bronze_path = Path(os.environ.get(
            "BRONZE_PATH", Path(__file__).resolve().parents[2] / "data" / "bronze"
        ))
    else:
        bronze_path = Path(bronze_path)
    LOGGER.info("Starting batch %s", batch_id)

    watermark = fetch_watermark(bronze_path)
    latest_posted_at = watermark

    for source in ("fish", "prices"):
        response, _ = fetch_json(session, f"{api_url}/{source}")
        upload_response(bucket, bronze_path, source, f"{source}_{batch_id}.json", response, batch_id, now)

    page = 1
    seen_pages = set()
    while page is not None:
        if type(page) is not int or page < 1 or page in seen_pages:
            raise ValueError(f"Invalid or repeated reviews page: {page!r}")
        seen_pages.add(page)
        params = {"page": page}
        if watermark is not None:
            params["since"] = watermark
        response, payload = fetch_json(session, f"{api_url}/reviews", params=params)
        if "next_page" not in payload:
            raise ValueError(f"Missing next_page in reviews page {page}")
        for review in payload["data"]:
            if not isinstance(review, dict) or "posted_at" not in review:
                raise ValueError(f"Review on page {page} is missing posted_at")
            posted_at = validate_posted_at(review["posted_at"])
            if watermark is not None and posted_at <= watermark:
                raise ValueError(f"Review on page {page} is not newer than the watermark")
            if latest_posted_at is None or posted_at > latest_posted_at:
                latest_posted_at = posted_at
        upload_response(
            bucket, bronze_path, "reviews", f"reviews_{batch_id}_page_{page}.json",
            response, batch_id, now,
        )
        page = payload["next_page"]

    if latest_posted_at is not None and latest_posted_at != watermark:
        save_watermark(bronze_path, latest_posted_at, batch_id)
    LOGGER.info("Completed batch %s", batch_id)
    return batch_id


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    # parser.add_argument("--bucket", required=True, help="GCS bucket name (without gs://)")
    parser.add_argument("--api-url", default="http://localhost:8000", help="Mock API base URL")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    # client = storage.Client()
    with requests.Session() as session:
        ingest(session, None, args.api_url)


if __name__ == "__main__":
    main()
