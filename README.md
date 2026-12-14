# AWS ETL/ELT Data Ingestion & Search Indexing Pipeline

An automated cloud data engineering pipeline built with **Python**, **Apache Airflow**, **AWS Step Functions (ASL JSON)**, **AWS Glue**, **PostgreSQL**, **Amazon DynamoDB**, **Amazon OpenSearch**, and **Pytest**. The pipeline ingests raw document batches from Amazon S3, enforces schema and null-threshold data quality gates, transforms records into curated analytical datasets, and performs idempotent upserts and bulk search indexing with retry backoff and dead-letter queue (DLQ) routing.

---

## Architecture & Data Flow

1. **Raw Ingestion (Amazon S3):** Raw JSON/JSONL document batches arrive in Amazon S3.
2. **Schema & Null-Threshold Quality Gate (`src/data_quality.py`):** Validates required fields, types, and null ratios before downstream writes; failed batches raise `DataQualityError` or route to Step Functions DLQ/SQS.
3. **Orchestration & Transformation:**
   - **Apache Airflow DAG (`dags/etl_search_indexing_dag.py`):** Coordinates batch validation, storage upserts, and search indexing tasks.
   - **AWS Step Functions (`step_functions/etl_search_indexing_state_machine.asl.json`):** Defines state transitions, retries, and error/DLQ handling in ASL JSON.
   - **AWS Glue PySpark Job (`glue_jobs/transform_records_glue_job.py`):** Normalizes raw records (`transform_raw_record`), computes content hashes and word counts, and prepares curated outputs for S3 Parquet.
4. **Parallel Storage & Search Indexing:**
   - **PostgreSQL Upsert Loader (`src/loaders.py`):** Performs idempotent upserts (`ON CONFLICT DO UPDATE` on `document_id`) into analytical tables (`sql/init_analytical_tables.sql`).
   - **DynamoDB Upsert Loader (`src/loaders.py`):** Executes `BatchWriteItem` upserts with exponential backoff retries.
   - **OpenSearch Bulk Indexer (`src/opensearch_indexer.py`):** Sends `_bulk` NDJSON payloads with retry logic and writes failed records to an S3 Dead-Letter Queue (`dead-letter/opensearch/batch=...`).

---

## Key Engineering Highlights

* **Idempotent Upserts:** Repeated runs over the same `document_id` update existing rows/items cleanly without creating duplicates in PostgreSQL or DynamoDB.
* **Resilient Retries & DLQ:** Transient failures use backoff retries, while unindexed OpenSearch documents are captured in S3 DLQ payloads with error context and batch metadata.
* **Strict Data Contracts:** Pydantic v2 models (`src/models.py`) and pipeline configuration (`config/pipeline_config.py`) enforce predictable schemas across ingestion and indexing.

---

## Repository Structure

```text
aws-etl-search-indexing-pipeline/
├── config/                 # Pipeline configuration and defaults
├── dags/                   # Apache Airflow DAG definition
├── glue_jobs/              # AWS Glue transformation logic
├── sql/                    # PostgreSQL analytical table DDL
├── src/                    # Models, quality gates, loaders, and OpenSearch indexer
├── step_functions/         # AWS Step Functions ASL state machine
├── tests/                  # Pytest unit and integration test suite
├── .env.example            # Environment variable template
└── pyproject.toml          # Dependencies and test configuration
```

---

## Local Setup & Verification

1. Create and activate a virtual environment, then install dependencies:

```cmd
python -m venv .venv
.venv\Scripts\activate
python -m pip install -e ".[dev]"
```

2. Run the test suite:

```cmd
python -m pytest
```

