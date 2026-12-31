001 - I will be using Google Cloud Platform due to existing knowledge of the platform, free credits with a new opening account, built in budgeting alerts and BigQuery which can act as the data warehouse for this project. It also offers the opportunity to use cloud storage buckets for the raw layer and pub/sub for steaming. 

002 - customer dimension will be type 2 specifically for the values of delivery address and postcode_district to reflect changes if they move or want a different address to send their order to. For other details such as email, phone and name, it will be type 1 - these values will be overwritten in reflect in older orders with the new values. 

003 - store dimension will be type 1 as stores will rarely change name / move location. If the store does happen to move location, it will be added as a new entry ( new store) to preserve history in records.

004 - fish dimension will need history as whether it is msc certified / its origin might change, so type 2 makes sense here

005 - date dimension will be fixed values loaded from a calendar as it will not need to change once loaded.

006 - customer email will be trimmed, lowercased and hashed using SHA-256 to create a normalised customer id, similar to how it is used as customer_ref in reviews. This makes it easier to query different order lines.

007 - Bronze ingestion strategy:

After a successful run, `_reports/<batch_id>.json` contains the batch ID,
elapsed time in seconds, number of HTTP retries, and records received and
landed for each API source. Skipped snapshots count as received but not landed;
review counts sum across pages. Duration covers the run up to report creation.
Failed runs do not generate a report. A report-writing failure is raised even
though some or all source data may already have been published.

- For fish and prices, the ingester skips snapshots whose checksum matches a
  bucket metadata sidecar with an existing payload. Changed snapshots are
  retained; stored content is not revalidated.
- API ingestion uses GCS only. The review watermark lives in
  `bronze/_state/reviews_watermark.json` in the bucket; existing local data is
  not imported or modified.
- Every review page uses the same starting watermark. All pages are fetched
  before upload, and the watermark is updated to the greatest `posted_at` only after uploads succeed. An empty incremental response creates no review file.
- There is no mechanism for a manifest recovery at this moment. Failed uploads or checkpoint updates can leave review files behind and cause duplicates on retry; inspect and reconcile affected batches manually. A failed snapshot or metadata upload can also leave orphaned objects. Old manifests are ignored.

Run only one API ingestion at a time against a bronze destination, including
across machines; overlapping runs can publish duplicate batches. The GCS
watermark generation check protects checkpoint updates but does not prevent
duplicate batches. This does not remove existing duplicates or repair legacy
partial batches. The separate file ingester remains local-only.

009 -  storage structure: 3 seperate buckets will be used for bronze, silver and gold layers. The bronze layer will contain the raw data as received from the source, the silver layer will contain cleaned and conformed data and the gold layer will contain the star schema ready for BI and ML.

gs://woc-fish-market-bronze/
gs://woc-fish-market-silver/
gs://woc-fish-market-gold/

Python scripts denoted 'bronze' will write to the bronze bucket, scripts denoted 'silver' will write to the silver bucket and scripts denoted 'gold' will write to the gold bucket.


010 - Delta Lake will be used to store the silver and gold layers as it allows for ACID transactions, schema enforcement and time travel. It works well with Google Cloud Storage and can be queried using Python with deltalake library. It also allows for easier data management and versioning of the data.

011 - The silver layer will not be partitioned as at 17,000 rows across roughly two years, daily partitioning could create hundreds of tiny files, making overhead greater than the data it saves reading.

