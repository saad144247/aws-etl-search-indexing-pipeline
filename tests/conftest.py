"""Shared pytest fixtures for S3, DynamoDB, PostgreSQL fakes, and OpenSearch fakes."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any

import boto3
import pytest
from moto import mock_aws

from src.models import DocumentRecord


@pytest.fixture(autouse=True)
def _set_test_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Set deterministic environment variables for unit and DAG tests."""
    monkeypatch.setenv("PIPELINE_ENV", "test")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("RAW_S3_BUCKET", "test-raw-bucket")
    monkeypatch.setenv("RAW_S3_PREFIX", "raw/docs")
    monkeypatch.setenv("CURATED_S3_BUCKET", "test-curated-bucket")
    monkeypatch.setenv("CURATED_S3_PREFIX", "curated/docs")
    monkeypatch.setenv("DLQ_S3_BUCKET", "test-dlq-bucket")
    monkeypatch.setenv("DLQ_S3_PREFIX", "dlq/opensearch")
    monkeypatch.setenv("DYNAMODB_TABLE_NAME", "test_searchable_docs")
    monkeypatch.setenv("OPENSEARCH_ENDPOINT", "http://localhost:9200")
    monkeypatch.setenv("OPENSEARCH_INDEX_NAME", "test-docs-index")
    monkeypatch.setenv("MAX_NULL_RATIO", "0.10")
    monkeypatch.setenv("MIN_RECORD_COUNT", "1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)


@pytest.fixture
def sample_raw_records() -> list[dict[str, Any]]:
    """Return valid raw document dictionaries for testing."""
    return [
        {
            "document_id": "doc-1001",
            "source_system": "cms",
            "title": "Distributed Indexing Guide",
            "body_text": "OpenSearch bulk APIs index documents efficiently across shards.",
            "category": "architecture",
            "author": "Alice Rivera",
            "tags": ["search", "opensearch", "etl"],
            "source_ingested_at": "2026-12-01T10:00:00Z",
        },
        {
            "document_id": "doc-1002",
            "source_system": "wiki",
            "title": "Idempotent Upsert Patterns",
            "body_text": "PostgreSQL ON CONFLICT and DynamoDB batch writes ensure idempotency.",
            "category": "databases",
            "author": "Bob Patel",
            "tags": "postgres,dynamodb",
            "source_ingested_at": "2026-12-01T10:05:00Z",
        },
    ]


@pytest.fixture
def sample_documents() -> list[DocumentRecord]:
    """Return validated DocumentRecord instances."""
    now = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    return [
        DocumentRecord(
            document_id="doc-1001",
            source_system="cms",
            title="Distributed Indexing Guide",
            body_text="OpenSearch bulk APIs index documents efficiently across shards.",
            category="architecture",
            author="Alice Rivera",
            tags=["search", "opensearch", "etl"],
            source_ingested_at=now,
            batch_id="batch-test-01",
        ),
        DocumentRecord(
            document_id="doc-1002",
            source_system="wiki",
            title="Idempotent Upsert Patterns",
            body_text="PostgreSQL ON CONFLICT and DynamoDB batch writes ensure idempotency.",
            category="databases",
            author="Bob Patel",
            tags=["postgres", "dynamodb"],
            source_ingested_at=now,
            batch_id="batch-test-01",
        ),
    ]


@pytest.fixture
def aws_mock_env(sample_raw_records: list[dict[str, Any]]) -> dict[str, Any]:
    """Provision mocked S3 buckets, sample raw file, and DynamoDB table via moto."""
    with mock_aws():
        region = os.environ["AWS_REGION"]
        s3 = boto3.client("s3", region_name=region)
        ddb = boto3.client("dynamodb", region_name=region)

        for bucket in ("test-raw-bucket", "test-curated-bucket", "test-dlq-bucket"):
            s3.create_bucket(Bucket=bucket)

        raw_key = "raw/docs/batch-test-01.jsonl"
        jsonl_body = "\n".join(json.dumps(r) for r in sample_raw_records) + "\n"
        s3.put_object(Bucket="test-raw-bucket", Key=raw_key, Body=jsonl_body.encode("utf-8"))

        table_name = "test_searchable_docs"
        ddb.create_table(
            TableName=table_name,
            KeySchema=[{"AttributeName": "document_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "document_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

        yield {
            "region": region,
            "s3": s3,
            "ddb": ddb,
            "raw_bucket": "test-raw-bucket",
            "raw_key": raw_key,
            "dlq_bucket": "test-dlq-bucket",
            "table_name": table_name,
        }


class InMemoryPostgresCursor:
    """In-memory test cursor simulating PostgreSQL UPSERT on curated_documents."""

    def __init__(self, store: dict[str, dict[str, Any]]) -> None:
        self._store = store
        self.rowcount = 0

    def __enter__(self) -> "InMemoryPostgresCursor":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def executemany(self, sql: str, params_seq: list[dict[str, Any]]) -> None:
        assert "ON CONFLICT (document_id) DO UPDATE" in sql
        for row in params_seq:
            doc_id = row["document_id"]
            existing = self._store.get(doc_id)
            if existing is None:
                self._store[doc_id] = dict(row)
                self.rowcount += 1
            else:
                hash_changed = existing.get("content_hash") != row.get("content_hash")
                batch_changed = existing.get("batch_id") != row.get("batch_id")
                if hash_changed or batch_changed:
                    self._store[doc_id] = dict(row)
                    self.rowcount += 1


class InMemoryPostgresConnection:
    """In-memory connection wrapper simulating psycopg connection."""

    def __init__(self, store: dict[str, dict[str, Any]]) -> None:
        self._store = store
        self.committed = False

    def __enter__(self) -> "InMemoryPostgresConnection":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def cursor(self) -> InMemoryPostgresCursor:
        return InMemoryPostgresCursor(self._store)

    def commit(self) -> None:
        self.committed = True


@pytest.fixture
def fake_pg_store() -> tuple[dict[str, dict[str, Any]], Any]:
    """Return backing store dictionary and connection factory callable."""
    store: dict[str, dict[str, Any]] = {}

    def factory() -> InMemoryPostgresConnection:
        return InMemoryPostgresConnection(store)

    return store, factory


class FakeOpenSearchIndices:
    """Minimal fake indices client for OpenSearchBulkIndexer tests."""

    def __init__(self) -> None:
        self.created_indices: dict[str, dict[str, Any]] = {}

    def exists(self, index: str) -> bool:
        return index in self.created_indices

    def create(self, index: str, body: dict[str, Any]) -> dict[str, Any]:
        self.created_indices[index] = body
        return {"acknowledged": True, "index": index}


class FakeOpenSearchClient:
    """Configurable fake OpenSearch client supporting partial failures and exception retries."""

    def __init__(
        self,
        fail_doc_ids: set[str] | None = None,
        raise_on_calls: int = 0,
    ) -> None:
        self.indices = FakeOpenSearchIndices()
        self.fail_doc_ids = fail_doc_ids or set()
        self.raise_on_calls = raise_on_calls
        self.bulk_calls: list[str] = []
        self.indexed_docs: dict[str, dict[str, Any]] = {}

    def bulk(self, body: str) -> dict[str, Any]:
        self.bulk_calls.append(body)
        if self.raise_on_calls > 0:
            self.raise_on_calls -= 1
            from opensearchpy.exceptions import TransportError

            raise TransportError(503, "Service Unavailable")

        lines = [line for line in body.strip().splitlines() if line.strip()]
        items: list[dict[str, Any]] = []

        for i in range(0, len(lines), 2):
            action_obj = json.loads(lines[i])
            doc_obj = json.loads(lines[i + 1])
            doc_id = action_obj["index"]["_id"]

            if doc_id in self.fail_doc_ids:
                items.append(
                    {
                        "index": {
                            "_index": action_obj["index"]["_index"],
                            "_id": doc_id,
                            "status": 400,
                            "error": {
                                "type": "mapper_parsing_exception",
                                "reason": f"Simulated failure for {doc_id}",
                            },
                        }
                    }
                )
            else:
                self.indexed_docs[doc_id] = doc_obj
                items.append(
                    {
                        "index": {
                            "_index": action_obj["index"]["_index"],
                            "_id": doc_id,
                            "status": 200,
                            "result": "updated",
                        }
                    }
                )

        return {"took": 4, "errors": any(doc_id in self.fail_doc_ids for doc_id in self.indexed_docs or self.fail_doc_ids), "items": items}