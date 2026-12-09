# Claims ETL on Google Cloud Dataproc (PySpark)

A parameterised PySpark job that cleans Medicare inpatient claims, quarantines bad records, and writes analytics-ready Parquet to Cloud Storage. It runs on a Dataproc cluster in Google Cloud and, with a `--local` flag, on a laptop.

## Overview

| | |
|---|---|
| **Goal** | Turn raw inpatient claims CSV into validated, partitioned Parquet |
| **Engine** | Apache Spark (PySpark) on Google Cloud Dataproc |
| **Storage** | Google Cloud Storage (`gs://`) |
| **Input** | CMS DE-SynPUF Sample 1 inpatient claims, 2008–2010 (66,773 claims) |
| **Output** | `claims/` Parquet partitioned by admission year, and a `quarantine/` table of rejected rows |

```mermaid
flowchart LR
  A["CMS DE-SynPUF CSV"] --> B["Cloud Storage: input/inpatient"]
  B --> C["Dataproc job: claims_etl.py"]
  C --> D["output/curated/claims (Parquet, partitioned by admit_yr)"]
  C --> E["output/curated/quarantine (rejected rows)"]
  D --> F["Dataproc job: check.py (read-back and partition pruning)"]
```

## Dataset

[CMS DE-SynPUF](https://www.cms.gov/Research-Statistics-Data-and-Systems/Downloadable-Public-Use-Files/SynPUFs) is a **synthetic** Medicare claims dataset. It contains no real patient data. The raw files are not stored in this repository; download Sample 1 from the CMS page and unzip it.

## What the pipeline does

1. Reads the inpatient CSV with a **declared schema** (no `inferSchema`, so types are fixed and codes keep their leading zeros).
2. Parses admission and discharge dates and derives `admit_yr`.
3. Flags a row as **bad** when the claim id is missing, the admission date is missing or unparseable, or the discharge date is earlier than the admission date. The flag is null-safe, so every row lands in exactly one output.
4. Writes valid rows, de-duplicated on `CLM_ID`, to `output/curated/claims`, partitioned by `admit_yr`.
5. Writes rejected rows to `output/curated/quarantine`, so nothing is silently dropped.
6. Prints the Spark version and the total and bad row counts to the job's driver output.

## Repository layout

```
.
├── claims_etl.py      # the PySpark job
├── check.py           # reads the output back and demonstrates partition pruning
└── README.md
```

## Prerequisites

- A Google Cloud project with billing enabled (the free trial is enough)
- The `gcloud` CLI, or **Cloud Shell** in the console (nothing to install)
- The CMS Sample 1 inpatient CSV: `DE1_0_2008_to_2010_Inpatient_Claims_Sample_1.csv`

## Setup

```bash
export PROJECT_ID=$(gcloud config get-value project)
export REGION=<your-region>          # for example asia-south1
export CLUSTER=<your-cluster-name>
export BUCKET=gcp_charan_learning_1

gcloud services enable dataproc.googleapis.com compute.googleapis.com
```

Upload the input data and the two scripts to Cloud Storage:

```bash
# input data
gcloud storage cp DE1_0_2008_to_2010_Inpatient_Claims_Sample_1.csv \
  gs://$BUCKET/dataproc-pyspark/input/inpatient

# job scripts
gcloud storage cp claims_etl.py check.py gs://$BUCKET/scripts/
```

Bucket layout after upload and a run:

```
gs://gcp_charan_learning_1/
├── scripts/
│   ├── claims_etl.py
│   └── check.py
└── dataproc-pyspark/
    ├── input/inpatient                    # the raw CSV
    └── output/curated/
        ├── claims/admit_yr=2008/ ...      # valid claims, partitioned by year
        └── quarantine/                    # rejected rows
```

## Create the cluster

A small **single-node** cluster is enough for this dataset. Adjust sizes to your project's quotas.

```bash
gcloud dataproc clusters create $CLUSTER \
  --region=$REGION \
  --single-node \
  --master-machine-type=n2-standard-4 \
  --master-boot-disk-size=100GB \
  --enable-component-gateway \
  --max-idle=60m \
  --properties="dataproc:dataproc.logging.stackdriver.job.driver.enable=true"
```

- `--enable-component-gateway` exposes the YARN and Spark web UIs in the console.
- `--max-idle=60m` deletes the cluster after an hour with no jobs, as a cost safety net.
- The `--properties` line sends job driver logs to Cloud Logging. It can only be set **when the cluster is created**.

## Run the ETL job

```bash
gcloud dataproc jobs submit pyspark \
  gs://$BUCKET/scripts/claims_etl.py \
  --cluster=$CLUSTER --region=$REGION \
  -- gs://$BUCKET/dataproc-pyspark/input/inpatient \
     gs://$BUCKET/dataproc-pyspark/output/curated
```

Everything after the `--` is passed to the script as arguments: the input path and the output path.

## Verify the output

List the result folders:

```bash
gcloud storage ls gs://$BUCKET/dataproc-pyspark/output/curated/claims/
gcloud storage ls gs://$BUCKET/dataproc-pyspark/output/curated/quarantine/
```

Expected: one folder per admission year (`admit_yr=2008/`, `admit_yr=2009/`, `admit_yr=2010/`) under `claims/`.

Then run `check.py`, which reads the Parquet back:

```python
# check.py
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check").getOrCreate()

df = spark.read.parquet("gs://gcp_charan_learning_1/dataproc-pyspark/output/curated/claims")
df.groupBy("admit_yr").count().orderBy("admit_yr").show()   # claims per year
df.filter("admit_yr = 2009").explain()                      # look for PartitionFilters
```

```bash
gcloud dataproc jobs submit pyspark \
  gs://$BUCKET/scripts/check.py \
  --cluster=$CLUSTER --region=$REGION
```

In the printed plan, `PartitionFilters` mentions `admit_yr = 2009`, which shows **partition pruning**: Spark reads only that year's folder.

## Monitor the job

| What | Where |
|---|---|
| Status, arguments and live driver output | Console → **Dataproc → Jobs** → job ID (set the region selector to `$REGION`) |
| Spark UI for a running job | Cluster → **Web Interfaces** → YARN ResourceManager → the application's tracking link |
| Spark UI for finished jobs | Cluster → **Web Interfaces** → Spark History Server |
| Searchable logs | **Logging → Logs Explorer** |
| Cluster CPU and memory | Cluster → **Monitoring** |

Logs Explorer queries:

```
resource.type="cloud_dataproc_job"
resource.labels.job_id="<JOB_ID>"
log_id("dataproc.job.driver")
```

Executor and container logs use `log_id("dataproc.job.yarn.container")`, and cluster-level logs use `resource.type="cloud_dataproc_cluster"`.

> **Note:** Job driver logs appear in Cloud Logging only if the cluster was created with
> `dataproc:dataproc.logging.stackdriver.job.driver.enable=true`. Without it, read the driver output on the job's page in the console, or from the staging bucket (`gcloud dataproc jobs describe <JOB_ID>` shows `driverOutputResourceUri`).

From the command line:

```bash
gcloud dataproc jobs list --region=$REGION
gcloud dataproc jobs describe <JOB_ID> --region=$REGION
gcloud dataproc jobs wait <JOB_ID> --region=$REGION
```

## Results

| Metric | Value |
|---|---|
| Input claims | 66,773 |
| Rejected (quarantined) rows | 0 |
| Valid claims written | 66,773 |
| Job duration on a single-node cluster | 2 min 23 sec |

## Run locally

The same script runs on a laptop with the `--local` flag, which adds the local master and loopback settings:

```bash
python claims_etl.py --local <path-to-input.csv> <output-folder>
```

On Windows, local Parquet writes need `winutils.exe` and `hadoop.dll`, with `HADOOP_HOME` set.

## Clean up

A running cluster uses credits even when idle. Delete it when finished:

```bash
gcloud dataproc clusters delete $CLUSTER --region=$REGION
gcloud dataproc clusters list --region=$REGION     # should be empty
```

The bucket costs very little to keep. To remove its contents as well:

```bash
gcloud storage rm --recursive gs://$BUCKET/dataproc-pyspark
```

## Design decisions

- **Declared schema** instead of `inferSchema`: faster, deterministic, and keeps codes such as `0389` as text.
- **Bad-row quarantine, not deletion:** invalid rows are written out so data loss is visible and auditable.
- **Null-safe quality flag:** `coalesce(condition, false)` prevents a row with a null test result from falling out of both the valid and quarantine outputs.
- **Partitioned Parquet:** columnar, compressed, and prunable by year.
- **`build_spark(local)`** is the only environment-specific code. On Dataproc the cluster supplies the master (YARN), so the session is created with just `appName` and `getOrCreate`.
- **Small pure functions** (`add_dates`, `bad_row_flag`) separate from `main`, so the transformations can be unit-tested without a cluster.
- **Scripts and data in Cloud Storage:** the cluster is disposable, so nothing important lives on it.

## Skills demonstrated

PySpark DataFrame API, explicit schemas, data-quality design, partitioned Parquet, Google Cloud Storage, Dataproc cluster and job lifecycle, cost control (single-node cluster, idle auto-delete, cleanup), job monitoring with the YARN and Spark UIs, and Cloud Logging.

## Data attribution

Data: CMS DE-SynPUF (synthetic public use files), Centers for Medicare & Medicaid Services. No real patient information is used or stored in this repository.
