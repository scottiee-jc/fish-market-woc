# Bronze data layout

## Location

Source files are stored in the local `data/bronze` folder, which is excluded
from git. API responses are stored under the `woc-fish-market-bronze/` prefix in GCS. Both use
source and ingest-date folders; the `name=value` style is also a common
convention that tools such as Spark and DuckDB can read as a column.

data/bronze/<source>/ingest_date=YYYY-MM-DD/<file>

For the original catalogue files, the ingest date is the date the file was
downloaded from the source. For the API, it is the date of the ingestion run,
followed by a batch ID and file name. Each run has a unique batch ID for
tracking and debugging.

gs://woc-fish-market-bronze/<source>/ingest_date=YYYY-MM-DD/batch=<batch_id>/<file>

The following tree combines the local file layout and GCS API layout for
illustration:


├── market_sales/
│   └── ingest_date=YYYY-MM-DD/
│       ├── fish_market_sales.csv
│       └── fish_market_sales.metadata.json
├── stores/
│   └── ingest_date=YYYY-MM-DD/
│       ├── stores.csv
│       └── stores.metadata.json
├── fish_catalogue/
│   └── ingest_date=YYYY-MM-DD/
│       ├── fish_catalogue.json
│       └── fish_catalogue.metadata.json
├── price_list/
│   └── ingest_date=YYYY-MM-DD/
│       ├── price_list.json
│       └── price_list.metadata.json
├── api_fish/
│   └── ingest_date=YYYY-MM-DD/
│       └── batch=<batch_id>/
│           ├── fish_<batch_id>.json
│           └── fish_<batch_id>.json.meta.json
├── api_prices/
│   └── ingest_date=YYYY-MM-DD/
│       └── batch=<batch_id>/
│           ├── prices_<batch_id>.json
│           └── prices_<batch_id>.json.meta.json
├── api_reviews/
│   └── ingest_date=YYYY-MM-DD/
│       └── batch=<batch_id>/
│           ├── reviews_<batch_id>_page_<page>.json
│           └── reviews_<batch_id>_page_<page>.json.meta.json
├── _reports/
│   └── <batch_id>.json
└── _state/
    └── reviews_watermark.json

## Landing local files

Run `python3 src/ingestion/land_bronze.py` from the project root, or run the
`land_bronze` IDE configuration without parameters. The script reads the
project's `data/raw` and `data/reference` folders and copies files into local
`data/bronze`. You can supply a different source directory as an argument and
set the `BRONZE_PATH` environment variable to change the local output folder.
Existing files with the same checksum in any date partition are skipped.
This script does not upload to GCS.

## Ingesting the mock API

Use Python 3.11 or later and install the project's dependencies:

```bash
pip install -r requirements.txt
```

To connect with the GCS instance, authenticate locally with Application Default Credentials. The account needs permission to list, read and create objects in the bucket, and to replace the watermark object (for example, Storage Object User):

```bash
gcloud auth application-default login
```

The API can be started in one terminal and the ingester from the project root in another:

```bash
# Terminal 1
python3 scripts/mock_api.py

# Terminal 2: bucket name only, without gs://
python3 src/ingestion/ingest_api.py --bucket woc-fish-market-bronze
```

The ingester stores each original JSON response under
`bronze/api_<source>/ingest_date=YYYY-MM-DD/batch=<batch_id>/`, with a
`.meta.json` sidecar containing the source URL, SHA-256 checksum,
ingestion timestamp and batch ID. Reviews are stored as one JSON object per API page, preserving the pagination envelope and original response bytes.
Existing local files are not changed. HTTP 503 responses are retried up to five total attempts with exponential backoff; each retry is logged.
- `src/ingestion/ingest_api.py` handles API requests and pagination;
- `src/ingestion/bronze_storage.py` handles GCS storage.
The separate `land_bronze.py` remains local-only.

After a successful run, `_reports/<batch_id>.json` contains the batch ID, duration, HTTP retry count and records received and landed per source. Skipped snapshots count as received but not landed.
Failed runs have no success report; a report-writing failure is raised even if some or all data has already been published.

For fish and prices, the ingester skips a snapshot when its bytes match a previously landed snapshot in the bucket. It compares the checksum in existing metadata sidecars and checks that the matching payload exists. 
- It does not recalculate checksums for stored objects. 
- Changed snapshots are retained.

The review watermark lives in `bronze/_state/reviews_watermark.json` in the bucket. An empty bucket starts a fresh history and does **not** import the existing local watermark or files.

Every review page uses the same starting watermark. All pages are fetched before uploading, and the watermark advances only after their uploads succeed. An empty incremental response creates no review file. Uploads are separate GCS object writes: a failed upload or checkpoint update can leave partial or complete review files without an updated watermark. This can cause duplicates on retry; inspect and reconcile affected batches manually. A failed snapshot or metadata upload can also leave orphaned objects. Old manifests are ignored. This could be a future improvement: a manifest file could be written after each successful upload, and the ingester could check it before uploading to avoid duplicates.

Run only one API ingestion at a time against a bucket, including from different machines. Overlapping runs can publish duplicate batches; the GCS watermark's generation check alone does not prevent this. This design assumes a stable mock API and a valid checkpoint. It does not repair legacy partial batches or detect late reviews at or before the watermark.