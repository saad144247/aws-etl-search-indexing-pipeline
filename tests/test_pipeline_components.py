"""Unit tests for schema/null quality validator, Glue transformation, loaders, and OpenSearch DLQ indexer."""

from __future__ import annotations

import json
from typing import Any

import pytest

from glue_jobs.transform_records_glue_job import parse_args, transform_raw_record
from src.data_quality import DataQualityError, S3SchemaNullQualityValidator
from src.loaders import DynamoDBUpsertLoader, PostgreSQLUpsertLoader
from src.models import DocumentRecord
from src.opensearch_indexer import OpenSearchBulkIndexer
from tests.conftest import FakeOpenSearchClient


def test_s3_validator_passes_valid_jsonl_object(aws_mock_env: dict[str, Any]) -> None:
    """Validate a clean S3 JSONL object and verify returned DocumentRecord instances."""
    validator = S3SchemaNullQualityValidator(
        s3_client=aws_mock_env["s3"],
        max_null_ratio=0.10,
        min_record_count=1,
    )
    records, report = validator.validate_s3_object(
        bucket=aws_mock_env["raw_bucket"],
        key=aws_mock_env["raw_key"],
        batch_id="batch-001",
    )

    assert report.passed is True
    assert report.total_records == 2
    assert report.valid_records == 2
    assert report.invalid_records == 0
    assert len(records) == 2
    assert all(isinstance(r, DocumentRecord) for r in records)
    assert all(r.batch_id == "batch-001" for r in records)
    assert all(r.content_hash is not None and len(r.content_hash) == 64 for r in records)


def test_s3_validator_fails_when_null_ratio_exceeds_threshold(aws_mock_env: dict[str, Any]) -> None:
    """Verify DataQualityError is raised when null ratio exceeds max_null_ratio."""
    bad_records = [
        {
            "document_id": "doc-bad-1",
            "source_system": "cms",
            "title": None,
            "body_text": "Some body content",
            "category": "news",
            "author": "Jane",
            "source_ingested_at": "2026-12-01T12:00:00Z",
        },
        {
            "document_id": "doc-bad-2",
            "source_system": "cms",
            "title": "Valid Title",
            "body_text": "Another body content",
            "category": "news",
            "author": "John",
            "source_ingested_at": "2026-12-01T12:00:00Z",
        },
    ]
    bad_key = "raw/docs/bad_nulls.json"
    aws_mock_env["s3"].put_object(
        Bucket=aws_mock_env["raw_bucket"],
        Key=bad_key,
        Body=json.dumps(bad_records).encode("utf-8"),
    )

    validator = S3SchemaNullQualityValidator(
        s3_client=aws_mock_env["s3"],
        max_null_ratio=0.10,
        min_record_count=1,
    )
    with pytest.raises(DataQualityError) as exc_info:
        validator.validate_s3_object(
            bucket=aws_mock_env["raw_bucket"],
            key=bad_key,
            batch_id="batch-bad-nulls",
        )

    assert exc_info.value.report is not None
    assert exc_info.value.report.passed is False
    assert exc_info.value.report.null_ratios["title"] == 0.5


def test_glue_transform_record_normalizes_fields_and_computes_hash() -> None:
    """Verify Glue record transformation normalizes whitespace, casing, tags, word_count, and hash."""
    raw = {
        "document_id": "  doc-99  ",
        "source_system": "  CRM_EXPORT ",
        "title": "  Quarterly   Report  ",
        "body_text": "Revenue   grew   by   twenty   percent  ",
        "category": "  Finance ",
        "author": "  Claire   Lin ",
        "tags": "q4, finance, , q4 ",
        "source_ingested_at": "2026-12-02T08:30:00Z",
    }
    curated = transform_raw_record(raw, batch_id="glue-batch-99")

    assert curated["document_id"] == "doc-99"
    assert curated["source_system"] == "crm_export"
    assert curated["title"] == "Quarterly Report"
    assert curated["body_text"] == "Revenue grew by twenty percent"
    assert curated["category"] == "finance"
    assert curated["author"] == "Claire Lin"
    assert curated["tags"] == ["finance", "q4"]
    assert curated["word_count"] == 5
    assert curated["batch_id"] == "glue-batch-99"
    assert len(curated["content_hash"]) == 64

    parsed = parse_args(
        [
            "--JOB_NAME",
            "test-glue-job",
            "--INPUT_S3_PATH",
            "s3://raw/input.jsonl",
            "--OUTPUT_S3_PATH",
            "s3://curated/output/",
            "--BATCH_ID",
            "b-123",
        ]
    )
    assert parsed.job_name == "test-glue-job"
    assert parsed.batch_id == "b-123"


def test_postgres_and_dynamodb_upsert_loaders_are_idempotent(
    aws_mock_env: dict[str, Any],
    fake_pg_store: tuple[dict[str, dict[str, Any]], Any],
    sample_documents: list[DocumentRecord],
) -> None:
    """Verify repeated upserts into PostgreSQL and DynamoDB remain idempotent without duplicates."""
    store, pg_factory = fake_pg_store
    pg_loader = PostgreSQLUpsertLoader(connection_factory=pg_factory)
    ddb_loader = DynamoDBUpsertLoader(
        dynamodb_client=aws_mock_env["ddb"],
        table_name=aws_mock_env["table_name"],
        max_retries=2,
        base_backoff_seconds=0.001,
    )

    first_pg = pg_loader.upsert_records(sample_documents)
    second_pg = pg_loader.upsert_records(sample_documents)
    assert first_pg == 2
    assert second_pg == 2
    assert len(store) == 2

    first_ddb = ddb_loader.upsert_records(sample_documents)
    second_ddb = ddb_loader.upsert_records(sample_documents)
    assert first_ddb == 2
    assert second_ddb == 2

    scan_resp = aws_mock_env["ddb"].scan(TableName=aws_mock_env["table_name"])
    assert scan_resp["Count"] == 2


def test_opensearch_bulk_indexer_retries_and_writes_dlq_on_persistent_failure(
    aws_mock_env: dict[str, Any],
    sample_documents: list[DocumentRecord],
) -> None:
    """Verify OpenSearchBulkIndexer indexes healthy docs and writes persistently failing docs to S3 DLQ."""
    fake_os = FakeOpenSearchClient(fail_doc_ids={"doc-1002"}, raise_on_calls=1)
    indexer = OpenSearchBulkIndexer(
        client=fake_os,
        s3_client=aws_mock_env["s3"],
        index_name="test-docs-index",
        dlq_bucket=aws_mock_env["dlq_bucket"],
        dlq_prefix="dlq/opensearch",
        bulk_size=10,
        max_retries=1,
        base_backoff_seconds=0.001,
    )
    indexer.ensure_index()
    assert fake_os.indices.exists("test-docs-index")

    stats = indexer.bulk_index_records(records=sample_documents, batch_id="batch-dlq-01")
    assert stats["indexed"] == 1
    assert stats["dlq_written"] == 1
    assert "doc-1001" in fake_os.indexed_docs
    assert "doc-1002" not in fake_os.indexed_docs

    listed = aws_mock_env["s3"].list_objects_v2(
        Bucket=aws_mock_env["dlq_bucket"],
        Prefix="dlq/opensearch/batch=batch-dlq-01/",
    )
    contents = listed.get("Contents", [])
    assert len(contents) == 1

    dlq_obj = aws_mock_env["s3"].get_object(
        Bucket=aws_mock_env["dlq_bucket"],
        Key=contents[0]["Key"],
    )
    dlq_lines = dlq_obj["Body"].read().decode("utf-8").strip().splitlines()
    assert len(dlq_lines) == 1
    dlq_record = json.loads(dlq_lines[0])
    assert dlq_record["record"]["document_id"] == "doc-1002"
    assert dlq_record["batch_id"] == "batch-dlq-01"