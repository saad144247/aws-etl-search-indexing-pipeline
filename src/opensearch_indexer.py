"""OpenSearch bulk indexer with retry backoff and S3 dead-letter queue (DLQ) fallback."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any, Optional, Sequence

from boto3.session import Session
from opensearchpy import OpenSearch, RequestsHttpConnection
from opensearchpy.exceptions import OpenSearchException

from src.models import DocumentRecord


class OpenSearchBulkIndexer:
    """Indexes DocumentRecord batches into OpenSearch and writes failed items to an S3 DLQ."""

    def __init__(
        self,
        client: OpenSearch,
        s3_client: Any,
        index_name: str,
        dlq_bucket: str,
        dlq_prefix: str = "dead-letter/opensearch",
        bulk_size: int = 500,
        max_retries: int = 3,
        base_backoff_seconds: float = 0.05,
    ) -> None:
        if bulk_size < 1:
            raise ValueError(f"bulk_size must be >= 1, got {bulk_size}")
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")
        self._os = client
        self._s3 = s3_client
        self.index_name = index_name
        self.dlq_bucket = dlq_bucket
        self.dlq_prefix = dlq_prefix.strip("/")
        self.bulk_size = bulk_size
        self.max_retries = max_retries
        self.base_backoff_seconds = base_backoff_seconds

    @classmethod
    def from_config(
        cls,
        endpoint: str,
        index_name: str,
        aws_region: str,
        dlq_bucket: str,
        dlq_prefix: str = "dead-letter/opensearch",
        username: Optional[str] = None,
        password: Optional[str] = None,
        verify_ssl: bool = False,
        aws_endpoint_url: Optional[str] = None,
        bulk_size: int = 500,
        max_retries: int = 3,
    ) -> "OpenSearchBulkIndexer":
        """Construct OpenSearchBulkIndexer from connection parameters."""
        http_auth = (username, password) if (username and password) else None
        os_client = OpenSearch(
            hosts=[endpoint],
            http_auth=http_auth,
            use_ssl=endpoint.lower().startswith("https"),
            verify_certs=verify_ssl,
            ssl_show_warn=verify_ssl,
            connection_class=RequestsHttpConnection,
        )
        session = Session(region_name=aws_region)
        s3_kwargs: dict[str, Any] = {}
        if aws_endpoint_url:
            s3_kwargs["endpoint_url"] = aws_endpoint_url
        s3_client = session.client("s3", **s3_kwargs)
        return cls(
            client=os_client,
            s3_client=s3_client,
            index_name=index_name,
            dlq_bucket=dlq_bucket,
            dlq_prefix=dlq_prefix,
            bulk_size=bulk_size,
            max_retries=max_retries,
        )

    def ensure_index(self) -> None:
        """Create the OpenSearch index with explicit text/keyword mappings if it does not exist."""
        if self._os.indices.exists(index=self.index_name):
            return
        body = {
            "settings": {
                "number_of_shards": 1,
                "number_of_replicas": 0,
            },
            "mappings": {
                "properties": {
                    "document_id": {"type": "keyword"},
                    "source_system": {"type": "keyword"},
                    "title": {"type": "text"},
                    "body_text": {"type": "text"},
                    "category": {"type": "keyword"},
                    "author": {"type": "keyword"},
                    "tags": {"type": "keyword"},
                    "word_count": {"type": "integer"},
                    "content_hash": {"type": "keyword"},
                    "source_ingested_at": {"type": "date"},
                    "processed_at": {"type": "date"},
                    "batch_id": {"type": "keyword"},
                }
            },
        }
        self._os.indices.create(index=self.index_name, body=body)

    @staticmethod
    def _build_ndjson_body(records: Sequence[DocumentRecord], index_name: str) -> str:
        """Build NDJSON bulk payload using document_id as _id for idempotent indexing."""
        lines: list[str] = []
        for rec in records:
            action = {"index": {"_index": index_name, "_id": rec.document_id}}
            lines.append(json.dumps(action, separators=(",", ":")))
            lines.append(json.dumps(rec.to_opensearch_doc(), separators=(",", ":")))
        return "\n".join(lines) + "\n"

    def _parse_bulk_response(
        self,
        response: dict[str, Any],
        records_in_chunk: Sequence[DocumentRecord],
    ) -> tuple[int, list[tuple[DocumentRecord, str]]]:
        """Parse OpenSearch _bulk response and return (succeeded_count, failed_records_with_reasons)."""
        items = response.get("items", [])
        succeeded = 0
        failures: list[tuple[DocumentRecord, str]] = []

        for idx, rec in enumerate(records_in_chunk):
            if idx >= len(items):
                failures.append((rec, "Missing item entry in OpenSearch bulk response"))
                continue
            item_entry = items[idx]
            action_result = item_entry.get("index") or item_entry.get("create") or {}
            status = int(action_result.get("status", 500))
            if 200 <= status < 300 and not action_result.get("error"):
                succeeded += 1
            else:
                error_info = action_result.get("error") or {"reason": f"HTTP status {status}"}
                failures.append((rec, json.dumps(error_info)))

        return succeeded, failures

    def write_dead_letter_records(
        self,
        failed_items: Sequence[tuple[DocumentRecord, str]],
        batch_id: str,
    ) -> int:
        """Persist failed OpenSearch records and error details to the configured S3 DLQ bucket."""
        if not failed_items:
            return 0

        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        dlq_key = f"{self.dlq_prefix}/batch={batch_id}/dlq_{timestamp}.jsonl"
        lines: list[str] = []
        for rec, reason in failed_items:
            dlq_entry = {
                "batch_id": batch_id,
                "index_name": self.index_name,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "error_reason": reason,
                "record": rec.to_opensearch_doc(),
            }
            lines.append(json.dumps(dlq_entry, separators=(",", ":")))

        payload = ("\n".join(lines) + "\n").encode("utf-8")
        self._s3.put_object(
            Bucket=self.dlq_bucket,
            Key=dlq_key,
            Body=payload,
            ContentType="application/x-ndjson",
        )
        return len(failed_items)

    def bulk_index_records(
        self,
        records: Sequence[DocumentRecord],
        batch_id: str,
    ) -> dict[str, int]:
        """Bulk index records with retries and write unrecoverable failures to the S3 DLQ."""
        if not records:
            return {"indexed": 0, "dlq_written": 0}

        total_indexed = 0
        total_dlq = 0

        for start in range(0, len(records), self.bulk_size):
            pending: list[DocumentRecord] = list(records[start : start + self.bulk_size])
            reasons_by_doc_id: dict[str, str] = {}
            attempt = 0

            while pending:
                ndjson_body = self._build_ndjson_body(pending, self.index_name)
                try:
                    response = self._os.bulk(body=ndjson_body)
                    succeeded, chunk_failures = self._parse_bulk_response(response, pending)
                    total_indexed += succeeded

                    if not chunk_failures:
                        pending = []
                        break

                    next_pending: list[DocumentRecord] = []
                    for failed_rec, reason in chunk_failures:
                        reasons_by_doc_id[failed_rec.document_id] = reason
                        next_pending.append(failed_rec)

                    if attempt >= self.max_retries:
                        pending = next_pending
                        break

                    attempt += 1
                    pending = next_pending
                    time.sleep(self.base_backoff_seconds * (2 ** (attempt - 1)))

                except OpenSearchException as exc:
                    for failed_rec in pending:
                        reasons_by_doc_id[failed_rec.document_id] = str(exc)
                    if attempt >= self.max_retries:
                        break
                    attempt += 1
                    time.sleep(self.base_backoff_seconds * (2 ** (attempt - 1)))

            if pending:
                dlq_payload = [
                    (rec, reasons_by_doc_id.get(rec.document_id, "Max bulk retries exhausted"))
                    for rec in pending
                ]
                total_dlq += self.write_dead_letter_records(dlq_payload, batch_id=batch_id)

        return {"indexed": total_indexed, "dlq_written": total_dlq}