"""Idempotent upsert loaders for PostgreSQL and Amazon DynamoDB."""

from __future__ import annotations

import json
import time
from typing import Any, Callable, Optional, Sequence

from boto3.session import Session

from src.models import DocumentRecord


class PostgreSQLUpsertLoader:
    """Idempotent UPSERT loader into PostgreSQL curated_documents table using ON CONFLICT (document_id)."""

    UPSERT_SQL = """
    INSERT INTO curated_documents (
        document_id,
        source_system,
        title,
        body_text,
        category,
        author,
        tags_json,
        word_count,
        content_hash,
        source_ingested_at,
        processed_at,
        batch_id
    )
    VALUES (
        %(document_id)s,
        %(source_system)s,
        %(title)s,
        %(body_text)s,
        %(category)s,
        %(author)s,
        %(tags_json)s::jsonb,
        %(word_count)s,
        %(content_hash)s,
        %(source_ingested_at)s,
        %(processed_at)s,
        %(batch_id)s
    )
    ON CONFLICT (document_id) DO UPDATE SET
        source_system = EXCLUDED.source_system,
        title = EXCLUDED.title,
        body_text = EXCLUDED.body_text,
        category = EXCLUDED.category,
        author = EXCLUDED.author,
        tags_json = EXCLUDED.tags_json,
        word_count = EXCLUDED.word_count,
        content_hash = EXCLUDED.content_hash,
        source_ingested_at = EXCLUDED.source_ingested_at,
        processed_at = EXCLUDED.processed_at,
        batch_id = EXCLUDED.batch_id
    WHERE curated_documents.content_hash IS DISTINCT FROM EXCLUDED.content_hash
       OR curated_documents.batch_id IS DISTINCT FROM EXCLUDED.batch_id;
    """

    def __init__(self, connection_factory: Callable[[], Any]) -> None:
        self._connection_factory = connection_factory

    @classmethod
    def from_dsn(cls, dsn: str) -> "PostgreSQLUpsertLoader":
        """Create a loader backed by psycopg connections."""
        import psycopg

        return cls(connection_factory=lambda: psycopg.connect(dsn))

    def upsert_records(self, records: Sequence[DocumentRecord]) -> int:
        """Upsert a sequence of DocumentRecord items idempotently within a single transaction."""
        if not records:
            return 0

        rows = [
            {
                "document_id": rec.document_id,
                "source_system": rec.source_system,
                "title": rec.title,
                "body_text": rec.body_text,
                "category": rec.category,
                "author": rec.author,
                "tags_json": json.dumps(rec.tags),
                "word_count": int(rec.word_count if rec.word_count is not None else 0),
                "content_hash": str(rec.content_hash),
                "source_ingested_at": rec.source_ingested_at,
                "processed_at": rec.processed_at,
                "batch_id": rec.batch_id,
            }
            for rec in records
        ]

        with self._connection_factory() as conn:
            with conn.cursor() as cur:
                cur.executemany(self.UPSERT_SQL, rows)
            conn.commit()

        return len(rows)


class DynamoDBUpsertLoader:
    """Idempotent PutItem batch writer for Amazon DynamoDB with exponential backoff on unprocessed items."""

    BATCH_SIZE = 25

    def __init__(
        self,
        dynamodb_client: Any,
        table_name: str,
        max_retries: int = 4,
        base_backoff_seconds: float = 0.05,
    ) -> None:
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")
        self._ddb = dynamodb_client
        self.table_name = table_name
        self.max_retries = max_retries
        self.base_backoff_seconds = base_backoff_seconds

    @classmethod
    def from_config(
        cls,
        region_name: str,
        table_name: str,
        endpoint_url: Optional[str] = None,
        max_retries: int = 4,
    ) -> "DynamoDBUpsertLoader":
        """Construct a DynamoDBUpsertLoader from AWS region and table name."""
        session = Session(region_name=region_name)
        kwargs: dict[str, Any] = {}
        if endpoint_url:
            kwargs["endpoint_url"] = endpoint_url
        client = session.client("dynamodb", **kwargs)
        return cls(dynamodb_client=client, table_name=table_name, max_retries=max_retries)

    @staticmethod
    def _serialize_attr_value(value: Any) -> dict[str, Any]:
        """Convert Python scalar/list values into DynamoDB AttributeValue dictionaries."""
        if isinstance(value, bool):
            return {"BOOL": value}
        if isinstance(value, int):
            return {"N": str(value)}
        if isinstance(value, float):
            return {"N": str(value)}
        if isinstance(value, list):
            return {"L": [DynamoDBUpsertLoader._serialize_attr_value(item) for item in value]}
        if value is None:
            return {"NULL": True}
        return {"S": str(value)}

    def _to_ddb_item(self, record: DocumentRecord) -> dict[str, dict[str, Any]]:
        """Serialize a DocumentRecord into DynamoDB wire format."""
        raw = record.to_dynamodb_item()
        return {key: self._serialize_attr_value(val) for key, val in raw.items()}

    def upsert_records(self, records: Sequence[DocumentRecord]) -> int:
        """Write records idempotently in chunks of 25 using PutRequest and retry unprocessed keys."""
        if not records:
            return 0

        items = [self._to_ddb_item(rec) for rec in records]
        written_count = 0

        for start in range(0, len(items), self.BATCH_SIZE):
            chunk = items[start : start + self.BATCH_SIZE]
            pending: list[dict[str, Any]] = [{"PutRequest": {"Item": item}} for item in chunk]
            attempt = 0

            while pending:
                response = self._ddb.batch_write_item(RequestItems={self.table_name: pending})
                unprocessed_map = response.get("UnprocessedItems", {})
                next_pending = unprocessed_map.get(self.table_name, [])
                processed_in_call = len(pending) - len(next_pending)
                written_count += max(0, processed_in_call)

                if not next_pending:
                    break

                if attempt >= self.max_retries:
                    raise RuntimeError(
                        f"DynamoDB batch_write_item exceeded max_retries={self.max_retries} "
                        f"with {len(next_pending)} unprocessed items for table '{self.table_name}'"
                    )

                attempt += 1
                pending = next_pending
                sleep_time = self.base_backoff_seconds * (2 ** (attempt - 1))
                time.sleep(sleep_time)

        return written_count