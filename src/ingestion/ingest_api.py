"""Land raw mock API responses and metadata locally."""
from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

if __package__:
    from . import bronze_storage as storage
else:
    import bronze_storage as storage

LOGGER = logging.getLogger(__name__)
MAX_ATTEMPTS = 5
REQUEST_TIMEOUT = 30
log_retry = before_sleep_log(LOGGER, logging.WARNING)


def is_http_503(exc):
    return (
        isinstance(exc, requests.HTTPError)
        and exc.response is not None
        and exc.response.status_code == 503
    )


def record_retry(retry_state):
    log_retry(retry_state)
    metrics = retry_state.kwargs.get("metrics")
    if metrics is not None:
        metrics["retries"] += 1


@retry(
    retry=retry_if_exception(is_http_503),
    stop=stop_after_attempt(MAX_ATTEMPTS),
    wait=wait_exponential(multiplier=1, min=1, max=10),
    before_sleep=record_retry,
    reraise=True,
)
def fetch_json(session, url, params=None, *, metrics=None):
    response = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    payload = response.json()

    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise ValueError(f"Unexpected JSON response from {response.url}")

    return response, payload


def ingest(session, bucket, api_url, bronze_path=None):
    started = monotonic()
    batch_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    api_url = api_url.rstrip("/")
    if bronze_path is None:
        bronze_path = Path(os.environ.get(
            "BRONZE_PATH", Path(__file__).resolve().parents[2] / "data" / "bronze"
        ))
    else:
        bronze_path = Path(bronze_path)
    metrics = {
        "retries": 0,
        "sources": {
            source: {"records_received": 0, "records_landed": 0}
            for source in ("fish", "prices", "reviews")
        },
    }
    with storage.ingestion_lock(bronze_path):
        staging_root = bronze_path / "_staging"
        staging_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=f"api_{batch_id}_", dir=staging_root) as directory:
            ingest_batch(session, api_url, bronze_path, Path(directory), batch_id, now, metrics)
        report = create_report(batch_id, metrics["retries"], monotonic() - started, metrics["sources"])
        report_path = bronze_path / "_reports" / f"{batch_id}.json"
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        LOGGER.info("Run report: %s", report_path)
    return batch_id


def ingest_batch(session, api_url, bronze_path, staging, batch_id, now, metrics):
    LOGGER.info("Starting batch %s", batch_id)
    watermark = storage.recover_reviews_checkpoint(bronze_path, storage.fetch_watermark(bronze_path))

    for source in ("fish", "prices"):
        response, payload = fetch_json(session, f"{api_url}/{source}", metrics=metrics)
        count = len(payload["data"])
        metrics["sources"][source]["records_received"] = count
        if storage.land_snapshot(bronze_path, staging, source, response, batch_id, now):
            metrics["sources"][source]["records_landed"] = count

    ingest_reviews(session, api_url, bronze_path, staging, batch_id, now, watermark, metrics)
    LOGGER.info("Completed batch %s", batch_id)
    return batch_id


def ingest_reviews(session, api_url, bronze_path, staging, batch_id, now, watermark, metrics):
    """Fetch all new review pages, then publish the complete batch."""
    latest_posted_at = watermark
    page = 1
    seen_pages = set()
    review_files = []
    while page is not None:
        if type(page) is not int or page < 1 or page in seen_pages:
            raise ValueError(f"Invalid or repeated reviews page: {page!r}")
        seen_pages.add(page)
        params = {"page": page}
        if watermark is not None:
            params["since"] = watermark
        response, payload = fetch_json(session, f"{api_url}/reviews", params=params, metrics=metrics)
        metrics["sources"]["reviews"]["records_received"] += len(payload["data"])
        if "next_page" not in payload:
            raise ValueError(f"Missing next_page in reviews page {page}")
        for review in payload["data"]:
            if not isinstance(review, dict) or "posted_at" not in review:
                raise ValueError(f"Review on page {page} is missing posted_at")
            posted_at = storage.validate_posted_at(review["posted_at"])
            if watermark is not None and posted_at <= watermark:
                raise ValueError(f"Review on page {page} is not newer than the watermark")
            if latest_posted_at is None or posted_at > latest_posted_at:
                latest_posted_at = posted_at
        if payload["data"]:
            filename = f"reviews_{batch_id}_page_{page}.json"
            checksum = storage.write_response(
                staging / "reviews", filename,
                response, batch_id, now,
            )
            review_files.append({"name": filename, "checksum": checksum})
        page = payload["next_page"]

    if latest_posted_at is not None and latest_posted_at != watermark:
        storage.publish_reviews(bronze_path, staging, batch_id, now, watermark, latest_posted_at, review_files)
        metrics["sources"]["reviews"]["records_landed"] = metrics["sources"]["reviews"]["records_received"]
    else:
        LOGGER.info("No new reviews")

def create_report(batch_id, retries, duration_seconds, sources):
    """Summarize records received and published during a successful run."""
    return {
        "batch_id": batch_id,
        "duration_seconds": duration_seconds,
        "retries": retries,
        "sources": sources,
    }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default="http://localhost:8000", help="Mock API base URL")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    with requests.Session() as session:
        ingest(session, None, args.api_url)


if __name__ == "__main__":
    main()
