# GCP Data Engineering Portfolio

Hands-on data engineering projects on Google Cloud, built around US healthcare claims data.

I am a data engineer with 12+ years of experience in ETL, data warehousing and US health insurance data (Medicare Advantage and ACA risk adjustment, CMS encounter submissions, X12 EDI). This repository shows how I design and build pipelines on Google Cloud. I am preparing for the Google Cloud Professional Data Engineer certification (expected Feb 2027).

## Featured project

### [Claims ETL on Dataproc (PySpark)](Dataproc/Pyspark/Claims_ETL_CSV_to_Parquet)

Cleans 66,773 synthetic Medicare inpatient claims (CMS DE-SynPUF) and writes analytics-ready Parquet to Cloud Storage.

- Reads with a declared schema, so diagnosis and provider codes keep their leading zeros
- Flags bad records (missing claim ID, unparseable or inconsistent dates) and routes them to a quarantine table, so nothing is silently dropped
- De-duplicates on claim ID and partitions the output by admission year
- Verifies partition pruning with a separate read-back job
- Runs on a Dataproc cluster, or locally with a `--local` flag

**Stack:** PySpark, Dataproc, Cloud Storage, Parquet

## All projects

| Project | Business problem | GCP services |
| --- | --- | --- |
| [Claims ETL on Dataproc](Dataproc/Pyspark/Claims_ETL_CSV_to_Parquet) | Validate and curate raw healthcare claims for analytics | Dataproc, PySpark, Cloud Storage |
| [Website traffic analysis with Dataform](Dataform/Website%20Traffic%20Analysis) | Model raw session data into staging and reporting tables, with data quality assertions | Dataform, BigQuery |
| [Event-driven file load](Cloud_Functions) | Load files into BigQuery automatically when they land in Cloud Storage | Cloud Functions, Cloud Storage, BigQuery, IAM |
| [Log processing on Dataproc](Dataproc/Pyspark/Simple_data_ingestion) | Turn raw web server logs into page view counts | Dataproc, PySpark, Cloud Storage |

## Skills shown

- **Batch processing:** PySpark on Dataproc, schema enforcement, partitioning, Parquet
- **Data modeling in BigQuery:** Dataform staging and core layers, `ref()` dependencies, assertions
- **Event-driven ingestion:** Cloud Storage triggers, BigQuery load jobs, service account permissions
- **Data quality:** bad-record quarantine, de-duplication, null and range checks

## Coming next

- Medallion version of the claims pipeline: Cloud Storage (bronze), PySpark (silver), Dataform models in BigQuery (gold)
- CMS-HCC risk score project: map diagnosis codes to HCC categories and calculate member risk scores
- Cloud Composer (Airflow) DAG to orchestrate ETL, transformations and data quality checks

## Data

All healthcare data used here is synthetic ([CMS DE-SynPUF](https://www.cms.gov/Research-Statistics-Data-and-Systems/Downloadable-Public-Use-Files/SynPUFs)). No real patient data is stored or processed.

## Contact

[LinkedIn](https://linkedin.com/in/charantejagr) · charan.gr.teja@gmail.com
