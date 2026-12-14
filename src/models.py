"""Pydantic data models for raw, curated, quality-checked, and indexed records."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


class DocumentRecord(BaseModel):
    """Canonical schema for ingested and transformed analytical/search documents."""

    document_id: str = Field(..., min_length=1, max_length=128)
    source_system: str = Field(..., min_length=1, max_length=64)
    title: str = Field(..., min_length=1)
    body_text: str = Field(..., min_length=1)
    category: str = Field(..., min_length=1, max_length=128)
    author: str = Field(..., min_length=1, max_length=256)
    tags: list[str] = Field(default_factory=list)
    word_count: Optional[int] = Field(default=None, ge=0)
    content_hash: Optional[str] = Field(default=None, min_length=64, max_length=64)
    source_ingested_at: datetime
    processed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    batch_id: str = Field(default="manual-batch", min_length=1, max_length=128)

    @field_validator("tags", mode="before")
    @classmethod
    def normalize_tags(cls, value: Any) -> list[str]:
        """Accept a list of strings or a JSON-encoded list string and normalize items."""
        if value is None:
            return []
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                return []
            if stripped.startswith("["):
                parsed = json.loads(stripped)
                if not isinstance(parsed, list):
                    raise ValueError("tags JSON string must decode to a list")
                return [str(item).strip() for item in parsed if str(item).strip()]
            return [part.strip() for part in stripped.split(",") if part.strip()]
        if isinstance(value, list):
            return [str(item).strip() for item in value if str(item).strip()]
        raise ValueError(f"Unsupported tags representation: {type(value).__name__}")

    @field_validator("source_ingested_at", "processed_at", mode="before")
    @classmethod
    def parse_timestamps(cls, value: Any) -> datetime:
        """Parse ISO-8601 strings or epoch timestamps into timezone-aware UTC datetimes."""
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, (int, float)):
            dt = datetime.fromtimestamp(float(value), tz=timezone.utc)
        elif isinstance(value, str):
            iso_str = value.strip()
            if iso_str.endswith("Z"):
                iso_str = iso_str[:-1] + "+00:00"
            dt = datetime.fromisoformat(iso_str)
        else:
            raise ValueError(f"Unsupported timestamp value: {value!r}")

        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    def model_post_init(self, __context: Any) -> None:
        """Compute deterministic word_count and SHA-256 content_hash when omitted."""
        if self.word_count is None:
            self.word_count = len(self.body_text.split())
        if self.content_hash is None:
            payload = "|".join(
                [
                    self.document_id.strip(),
                    self.source_system.strip(),
                    self.title.strip(),
                    self.body_text.strip(),
                    self.category.strip(),
                    self.author.strip(),
                    ",".join(sorted(self.tags)),
                ]
            )
            self.content_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def to_opensearch_doc(self) -> dict[str, Any]:
        """Serialize record into an OpenSearch document payload."""
        return {
            "document_id": self.document_id,
            "source_system": self.source_system,
            "title": self.title,
            "body_text": self.body_text,
            "category": self.category,
            "author": self.author,
            "tags": self.tags,
            "word_count": self.word_count,
            "content_hash": self.content_hash,
            "source_ingested_at": self.source_ingested_at.isoformat(),
            "processed_at": self.processed_at.isoformat(),
            "batch_id": self.batch_id,
        }

    def to_dynamodb_item(self) -> dict[str, Any]:
        """Serialize record into a DynamoDB-compatible dictionary."""
        return {
            "document_id": self.document_id,
            "source_system": self.source_system,
            "title": self.title,
            "category": self.category,
            "author": self.author,
            "tags": self.tags,
            "word_count": int(self.word_count if self.word_count is not None else 0),
            "content_hash": str(self.content_hash),
            "source_ingested_at": self.source_ingested_at.isoformat(),
            "processed_at": self.processed_at.isoformat(),
            "batch_id": self.batch_id,
        }


class QualityReport(BaseModel):
    """Result summary produced by schema and null-threshold validation."""

    s3_bucket: str
    s3_key: str
    total_records: int
    valid_records: int
    invalid_records: int
    null_ratios: dict[str, float]
    max_allowed_null_ratio: float
    passed: bool
    failure_reasons: list[str] = Field(default_factory=list)


class PipelineRunResult(BaseModel):
    """End-to-end execution metrics for a batch run."""

    batch_id: str
    curated_count: int
    postgres_upserted: int
    dynamodb_upserted: int
    opensearch_indexed: int
    opensearch_dlq_written: int