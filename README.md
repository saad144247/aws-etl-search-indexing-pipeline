\# AWS ETL/ELT Data Ingestion \& Search Indexing Pipeline



An automated cloud data engineering pipeline built with \*\*Python\*\*, \*\*Apache Airflow\*\*, \*\*AWS Step Functions (ASL JSON)\*\*, \*\*AWS Glue\*\*, \*\*PostgreSQL\*\*, \*\*Amazon DynamoDB\*\*, \*\*Amazon OpenSearch\*\*, and \*\*Pytest\*\*. The pipeline ingests raw document batches from Amazon S3, enforces schema and null-threshold data quality gates, transforms records into curated analytical datasets, and performs idempotent upserts and bulk search indexing with retry backoff and dead-letter queue (DLQ) routing.



\---



\## Architecture \& Data Flow



```text

Raw JSON / JSONL (Amazon S3)

&#x20;       │

&#x20;       ▼

\[1. S3 Schema \& Null-Threshold Quality Gate] (src/data\_quality.py)

&#x20;       │  └── Fails -> DataQualityError / Step Functions DLQ \& SQS

&#x20;       ▼

\[2. Orchestration \& Transformation]

&#x20;       ├── Apache Airflow DAG (dags/etl\_search\_indexing\_dag.py)

&#x20;       ├── AWS Step Functions ASL (step\_functions/etl\_search\_indexing\_state\_machine.asl.json)

&#x20;       └── AWS Glue PySpark Job (glue\_jobs/transform\_records\_glue\_job.py) -> Curated S3 Parquet

&#x20;       │

&#x20;       ▼

\[3. Parallel Curated Storage \& Search Indexing]

&#x20;       ├── PostgreSQL Upsert Loader (ON CONFLICT DO UPDATE on document\_id)

&#x20;       ├── DynamoDB Upsert Loader (BatchWriteItem with exponential backoff)

&#x20;       └── OpenSearch Bulk Indexer (\_bulk NDJSON + retry + S3 DLQ on failure)

