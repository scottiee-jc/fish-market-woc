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

- For fish and prices, the ingester skips a snapshot when its bytes match a previously landed snapshot, including files in the original flat layout.
- Changed snapshots are retained. The review watermark lives in `_state/reviews_watermark.json` under the local bronze directory. 
- Every page uses the same starting watermark. Pages are written under `_staging`, then the
complete batch is moved into bronze in one operation. Only then is the
watermark replaced with the greatest `posted_at`
    - if that replacement fails, the next run recovers it from the published batch's manifest. An empty
    incremental response creates no review file. An interrupted process can leave files in `_staging`, which are not published or read as bronze data.

The API ingester takes a local exclusive lock, so run only one copy against a
bronze directory at a time. This design assumes a local filesystem with atomic
rename and does not implement GCS uploads. It prevents duplicates for a stable
mock API and a valid checkpoint; it does not remove existing duplicates or
repair legacy partial batches. 