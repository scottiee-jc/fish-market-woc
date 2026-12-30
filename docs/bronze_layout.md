# Bronze data layout


## Location

- A local folder excluded from git (`data/bronze`)
- within the bronze folder it will have another folder labelled with the name of the source
- within that it will contain a folder marked with the ingest date which is where the file will sit
    - The name=value style is also a common convention that tools such as Spark and DuckDB can read as a column.

data/bronze/<source>/ingest_date=YYYY-MM-DD/<file>

when using a cloud storage bucket, the same structure will be used, but with the bucket name at the start of the path.

<bucket>/bronze/<source>/ingest_date=YYYY-MM-DD/<file>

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
│       ├── fish.json
│       └── fish.metadata.json
├── api_prices/
│   └── ingest_date=YYYY-MM-DD/
│       ├── prices.json
│       └── prices.metadata.json
├── api_reviews/
│   └── ingest_date=YYYY-MM-DD/
│       ├── reviews_<batch_id>.jsonl
│       └── reviews_<batch_id>.metadata.json
├── _state/
│   └── reviews_watermark.json           # stores latest posted_at loaded
└── _reports/
    └── <batch_id>.json

## Landing local files

Run `python3 src/ingestion/land_bronze.py` from the project root, or run the
`land_bronze` IDE configuration without parameters. The script reads the
project's `data/raw` and `data/reference` folders and copies files into local
`data/bronze`. You can supply a different source directory as an argument and
set the `BRONZE_PATH` environment variable to change the local output folder.
Existing files with the same checksum in today's partition are skipped.
This script does not upload to GCS.

## Ingesting the mock API locally

Use Python 3.11 or later and install the project's dependencies:

```bash
pip install -r requirements.txt
```

Start the API in one terminal and run the ingester from the project root in another:

```bash
python3 scripts/mock_api.py
python3 src/ingestion/ingest_api.py
```

Use `--api-url http://localhost:9000` if the API runs on a different port.
The ingester stores each original JSON response locally under
`data/bronze/api_<source>/ingest_date=YYYY-MM-DD/`, with a batch ID in its
name and a `.meta.json` sidecar containing the source URL, SHA-256 checksum,
ingestion timestamp and batch ID. Reviews are stored as one JSON object per
API page, preserving the pagination envelope and original response bytes.
Set `BRONZE_PATH` to change the local output directory.
HTTP 503 responses are retried up to five total attempts with exponential
backoff; each retry is logged. GCS uploads are currently disabled.

The reviews watermark lives in `_state/reviews_watermark.json` under the local
bronze directory. Every review page uses the same starting watermark; after all
pages have been saved successfully, the watermark is replaced atomically with
the greatest `posted_at`. With no new reviews, it stays unchanged. If a run
fails, its watermark stays unchanged, but files already written remain. A retry
can therefore duplicate those partial results; full idempotency is not yet
implemented. The API uses a strict `since` comparison, so reviews arriving late
with timestamps at or before the watermark also require a separate overlap and
deduplication strategy.

The previous implementation could save an ingestion timestamp as the watermark.
If the script reports an invalid watermark, inspect the existing state and
recover the correct latest successfully loaded review timestamp before running
again. The run report shown above is not yet implemented.