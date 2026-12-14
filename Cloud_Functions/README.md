# Event-Driven File Load: Cloud Storage to BigQuery with Cloud Functions

A Cloud Function that loads a CSV file into BigQuery as soon as the file lands in a Cloud Storage bucket. No scheduler and no servers: the upload itself triggers the load.

## Overview

| | |
| --- | --- |
| **Goal** | Load files into BigQuery automatically when they arrive, instead of waiting for a batch job |
| **Trigger** | Cloud Storage object finalize event (a new file is fully uploaded) |
| **Compute** | Cloud Functions (Python 3.11) |
| **Destination** | BigQuery table, appended on every load |
| **Deployment** | One script, `deploy.sh`, that creates the bucket, dataset, table and IAM bindings, then deploys the function |

```mermaid
flowchart LR
  A["File uploaded"] --> B["Cloud Storage bucket"]
  B -- "object finalize event" --> C["Cloud Function: gcs_to_bigquery"]
  C -- "BigQuery load job" --> D["BigQuery table"]
  C --> E["Cloud Logging"]
```

## How it works

1. A CSV file is uploaded to the trigger bucket.
2. Cloud Storage emits an object finalize event, which invokes the function with the bucket and file name.
3. The function reads the target project, dataset and table from environment variables and stops with a clear error if any is missing.
4. It starts a BigQuery load job from the file's `gs://` URI: CSV format, header row skipped, rows appended to the table.
5. It waits for the job to finish and logs the number of rows loaded. If the load fails, it logs the error and re-raises it, so the failure shows in Cloud Logging and the function's error metrics.

## Repository layout

```
Cloud_Functions/
├── main.py            # the function: gcs_to_bigquery(event, context)
├── requirements.txt   # google-cloud-bigquery, google-cloud-storage
├── deploy.sh          # creates resources, grants IAM roles, deploys the function
├── sample_file.csv    # 4 test rows: id, name, email
└── README.md
```

## Configuration

The function takes its settings from environment variables, which `deploy.sh` sets at deploy time:

| Variable | Purpose |
| --- | --- |
| `GCP_PROJECT` | Project that holds the BigQuery dataset |
| `BIGQUERY_DATASET_ID` | Target dataset |
| `BIGQUERY_TABLE_ID` | Target table |

Edit the variables at the top of `deploy.sh` (`BUCKET_NAME`, `FUNCTION_NAME`, `BIGQUERY_DATASET`, `BIGQUERY_TABLE`, `REGION`) before running it.

## Permissions

`deploy.sh` grants the roles the pipeline needs:

| Account | Role | Why |
| --- | --- | --- |
| Compute Engine default service account (the function's runtime identity) | `roles/bigquery.jobUser` | Run BigQuery load jobs |
| Cloud Storage service agent | `roles/storage.objectViewer` on the bucket | Read objects in the trigger bucket |
| Cloud Storage service agent | `roles/pubsub.publisher` | Publish the storage events that trigger the function |

## Deploy and test

Run from this folder in Cloud Shell, or anywhere the `gcloud` and `bq` CLIs are signed in:

```bash
chmod +x deploy.sh
./deploy.sh
```

Upload the sample file to trigger a load:

```bash
gcloud storage cp sample_file.csv gs://<your-bucket-name>/
```

Check the function's logs and the loaded rows:

```bash
gcloud functions logs read gcs_to_bigquery --region=us-central1 --limit=20

bq query --use_legacy_sql=false \
  'SELECT * FROM `<your-project>.charan_sandbox.employee_details`'
```

## Design choices and next steps

This is a minimal version. In production I would change the following:

- **Explicit schema instead of auto-detect.** Auto-detect is convenient for a demo, but a declared schema keeps types stable and rejects malformed files.
- **Idempotent loads.** Appending means a re-uploaded file loads twice. A load-audit table keyed on file name, or a staging table plus `MERGE`, would prevent duplicates.
- **Dedicated service account.** Run the function as its own service account with only `bigquery.jobUser`, `bigquery.dataEditor` on the dataset, and `storage.objectViewer` on the bucket, instead of the Compute Engine default account.
- **File filtering and routing.** Check the file extension and folder prefix, so only expected files load and each source goes to its own table.
- **Dead-letter handling.** Move files that fail to load into an `error/` prefix and alert on them.
