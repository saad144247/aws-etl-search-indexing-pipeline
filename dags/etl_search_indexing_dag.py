"""Apache Airflow DAG orchestrating S3 ingestion, data quality checks, Glue/Step Functions, and indexers."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from config.pipeline_config import get_config
from src.data_quality import S3SchemaNullQualityValidator
from src.loaders import DynamoDBUpsertLoader, PostgreSQLUpsertLoader
from src.models import DocumentRecord, PipelineRunResult
from src.opensearch_indexer import OpenSearchBulkIndexer


def _resolve_raw_s3_key(ti: Any, dag_run: Any, conf: dict[str, Any]) -> str:
    """Resolve target S3 object key from DAG run conf, XCom, or default prefix."""
    if conf and conf.get("raw_s3_key"):
        return str(conf["raw_s3_key"]).strip()
    from_xcom = ti.xcom_pull(task_ids="discover_raw_s3_object", key="raw_s3_key")
    if from_xcom:
        return str(from_xcom).strip()
    run_id = getattr(dag_run, "run_id", "manual_run")
    prefix = get_config().raw_s3_prefix
    return f"{prefix}/{run_id}.jsonl"


def discover_raw_s3_object(ti: Any, dag_run: Any, **context: Any) -> str:
    """Identify the raw S3 object key to process for this DAG run."""
    conf = (dag_run.conf or {}) if dag_run else {}
    key = _resolve_raw_s3_key(ti=ti, dag_run=dag_run, conf=conf)
    ti.xcom_push(key="raw_s3_key", value=key)
    return key


def validate_s3_schema_and_nulls(ti: Any, dag_run: Any, **context: Any) -> dict[str, Any]:
    """Run S3 schema and null-threshold quality checks and push validated records via XCom."""
    cfg = get_config()
    conf = (dag_run.conf or {}) if dag_run else {}
    bucket = str(conf.get("raw_s3_bucket") or cfg.raw_s3_bucket)
    key = _resolve_raw_s3_key(ti=ti, dag_run=dag_run, conf=conf)
    batch_id = str(conf.get("batch_id") or getattr(dag_run, "run_id", "batch_run"))

    validator = S3SchemaNullQualityValidator.from_config(
        region_name=cfg.aws_region,
        endpoint_url=cfg.aws_endpoint_url,
        max_null_ratio=float(conf.get("max_null_ratio", cfg.max_null_ratio)),
        min_record_count=int(conf.get("min_record_count", cfg.min_record_count)),
    )
    valid_records, report = validator.validate_s3_object(bucket=bucket, key=key, batch_id=batch_id)

    serialized_records = [rec.model_dump(mode="json") for rec in valid_records]
    ti.xcom_push(key="validated_records_json", value=json.dumps(serialized_records))
    ti.xcom_push(key="quality_report", value=report.model_dump(mode="json"))
    return report.model_dump(mode="json")


def trigger_glue_or_step_function(ti: Any, dag_run: Any, **context: Any) -> dict[str, Any]:
    """Start AWS Step Functions state machine or AWS Glue job when enabled via environment/conf."""
    import boto3

    cfg = get_config()
    conf = (dag_run.conf or {}) if dag_run else {}
    batch_id = str(conf.get("batch_id") or getattr(dag_run, "run_id", "batch_run"))
    raw_key = _resolve_raw_s3_key(ti=ti, dag_run=dag_run, conf=conf)
    mode = str(conf.get("orchestration_mode") or os.getenv("ORCHESTRATION_MODE", "local")).lower()

    if mode == "step_functions":
        sfn = boto3.client("stepfunctions", **cfg.boto3_client_kwargs())
        payload = {
            "batch_id": batch_id,
            "raw_s3_bucket": cfg.raw_s3_bucket,
            "raw_s3_key": raw_key,
            "glue_job_name": cfg.glue_job_name,
            "input_s3_path": f"s3://{cfg.raw_s3_bucket}/{raw_key}",
            "output_s3_path": f"s3://{cfg.curated_s3_bucket}/{cfg.curated_s3_prefix}/batch={batch_id}/",
            "dlq_s3_bucket": cfg.dlq_s3_bucket,
            "max_null_ratio": cfg.max_null_ratio,
        }
        resp = sfn.start_execution(
            stateMachineArn=cfg.step_function_arn,
            name=f"{batch_id[:70]}_{int(datetime.utcnow().timestamp())}",
            input=json.dumps(payload),
        )
        return {"mode": "step_functions", "execution_arn": resp["executionArn"]}

    if mode == "glue":
        glue = boto3.client("glue", **cfg.boto3_client_kwargs())
        resp = glue.start_job_run(
            JobName=cfg.glue_job_name,
            Arguments={
                "--INPUT_S3_PATH": f"s3://{cfg.raw_s3_bucket}/{raw_key}",
                "--OUTPUT_S3_PATH": f"s3://{cfg.curated_s3_bucket}/{cfg.curated_s3_prefix}/batch={batch_id}/",
                "--BATCH_ID": batch_id,
            },
        )
        return {"mode": "glue", "job_run_id": resp["JobRunId"]}

    return {"mode": "local", "batch_id": batch_id, "status": "curated_in_memory"}


def _load_validated_records(ti: Any) -> list[DocumentRecord]:
    """Deserialize validated DocumentRecord list from XCom."""
    raw_json = ti.xcom_pull(task_ids="validate_s3_schema_and_nulls", key="validated_records_json")
    if not raw_json:
        return []
    items = json.loads(raw_json)
    return [DocumentRecord.model_validate(item) for item in items]


def upsert_postgres_and_dynamodb(ti: Any, dag_run: Any, **context: Any) -> dict[str, int]:
    """Upsert curated records idempotently into PostgreSQL and DynamoDB."""
    cfg = get_config()
    conf = (dag_run.conf or {}) if dag_run else {}
    records = _load_validated_records(ti)
    skip_pg = bool(conf.get("skip_postgres", False))
    skip_ddb = bool(conf.get("skip_dynamodb", False))

    pg_count = 0
    if not skip_pg:
        pg_loader = PostgreSQLUpsertLoader.from_dsn(cfg.postgres_dsn())
        pg_count = pg_loader.upsert_records(records)

    ddb_count = 0
    if not skip_ddb:
        ddb_loader = DynamoDBUpsertLoader.from_config(
            region_name=cfg.aws_region,
            table_name=cfg.dynamodb_table_name,
            endpoint_url=cfg.aws_endpoint_url,
            max_retries=cfg.dynamodb_max_retries,
        )
        ddb_count = ddb_loader.upsert_records(records)

    result = {"postgres_upserted": pg_count, "dynamodb_upserted": ddb_count}
    ti.xcom_push(key="loader_counts", value=result)
    return result


def index_opensearch_with_dlq(ti: Any, dag_run: Any, **context: Any) -> dict[str, Any]:
    """Bulk index curated documents into OpenSearch with retry and S3 DLQ dead-letter fallback."""
    cfg = get_config()
    conf = (dag_run.conf or {}) if dag_run else {}
    batch_id = str(conf.get("batch_id") or getattr(dag_run, "run_id", "batch_run"))
    records = _load_validated_records(ti)

    indexer = OpenSearchBulkIndexer.from_config(
        endpoint=str(conf.get("opensearch_endpoint") or cfg.opensearch_endpoint),
        index_name=str(conf.get("opensearch_index_name") or cfg.opensearch_index_name),
        aws_region=cfg.aws_region,
        dlq_bucket=str(conf.get("dlq_s3_bucket") or cfg.dlq_s3_bucket),
        dlq_prefix=cfg.dlq_s3_prefix,
        username=cfg.opensearch_username,
        password=cfg.opensearch_password,
        verify_ssl=cfg.opensearch_verify_ssl,
        aws_endpoint_url=cfg.aws_endpoint_url,
        bulk_size=cfg.opensearch_bulk_size,
        max_retries=cfg.opensearch_max_retries,
    )
    if bool(conf.get("ensure_os_index", False)):
        indexer.ensure_index()

    os_stats = indexer.bulk_index_records(records=records, batch_id=batch_id)
    loader_counts = ti.xcom_pull(task_ids="upsert_postgres_and_dynamodb", key="loader_counts") or {}

    summary = PipelineRunResult(
        batch_id=batch_id,
        curated_count=len(records),
        postgres_upserted=int(loader_counts.get("postgres_upserted", 0)),
        dynamodb_upserted=int(loader_counts.get("dynamodb_upserted", 0)),
        opensearch_indexed=int(os_stats.get("indexed", 0)),
        opensearch_dlq_written=int(os_stats.get("dlq_written", 0)),
    ).model_dump(mode="json")

    ti.xcom_push(key="pipeline_summary", value=summary)
    return summary


default_args: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="aws_etl_search_indexing_pipeline",
    default_args=default_args,
    description="Ingests raw S3 documents, runs schema/null checks, transforms via Glue/Step Functions, and indexes to PostgreSQL, DynamoDB, and OpenSearch.",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["aws", "etl", "elt", "glue", "step-functions", "opensearch", "dynamodb", "postgres"],
) as dag:
    t_discover = PythonOperator(
        task_id="discover_raw_s3_object",
        python_callable=discover_raw_s3_object,
    )

    t_validate = PythonOperator(
        task_id="validate_s3_schema_and_nulls",
        python_callable=validate_s3_schema_and_nulls,
    )

    t_transform = PythonOperator(
        task_id="trigger_glue_or_step_function",
        python_callable=trigger_glue_or_step_function,
    )

    t_upsert_stores = PythonOperator(
        task_id="upsert_postgres_and_dynamodb",
        python_callable=upsert_postgres_and_dynamodb,
    )

    t_index_search = PythonOperator(
        task_id="index_opensearch_with_dlq",
        python_callable=index_opensearch_with_dlq,
    )

    t_discover >> t_validate >> t_transform >> t_upsert_stores >> t_index_search