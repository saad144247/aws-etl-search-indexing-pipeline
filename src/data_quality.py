"""S3 ingestion, schema validation, and null-threshold quality checks."""

from __future__ import annotations

import json
from typing import Any, Optional

from boto3.session import Session
from pydantic import ValidationError

from src.models import DocumentRecord, QualityReport


class DataQualityError(Exception):
    """Raised when an S3 dataset fails schema or null-threshold checks."""

    def __init__(self, message: str, report: Optional[QualityReport] = None) -> None:
        super().__init__(message)
        self.report = report


class S3SchemaNullQualityValidator:
    """Reads raw JSON/JSONL records from S3, enforces schema & null thresholds, and returns valid records."""

    REQUIRED_FIELDS: tuple[str, ...] = (
        "document_id",
        "source_system",
        "title",
        "body_text",
        "category",
        "author",
        "source_ingested_at",
    )

    MONITORED_NULL_FIELDS: tuple[str, ...] = (
        "document_id",
        "source_system",
        "title",
        "body_text",
        "category",
        "author",
        "source_ingested_at",
    )

    def __init__(
        self,
        s3_client: Any,
        max_null_ratio: float = 0.10,
        min_record_count: int = 1,
    ) -> None:
        if not 0.0 <= max_null_ratio <= 1.0:
            raise ValueError(f"max_null_ratio must be in [0.0, 1.0], got {max_null_ratio}")
        if min_record_count < 0:
            raise ValueError(f"min_record_count must be >= 0, got {min_record_count}")
        self._s3 = s3_client
        self.max_null_ratio = max_null_ratio
        self.min_record_count = min_record_count

    @classmethod
    def from_config(cls, region_name: str, endpoint_url: Optional[str] = None, **kwargs: Any) -> "S3SchemaNullQualityValidator":
        """Construct validator using a boto3 S3 client."""
        session = Session(region_name=region_name)
        client_kwargs: dict[str, Any] = {}
        if endpoint_url:
            client_kwargs["endpoint_url"] = endpoint_url
        s3_client = session.client("s3", **client_kwargs)
        return cls(s3_client=s3_client, **kwargs)

    @staticmethod
    def _parse_payload_bytes(raw_bytes: bytes) -> list[dict[str, Any]]:
        """Parse JSON array or newline-delimited JSON (JSONL) bytes into a list of dicts."""
        text = raw_bytes.decode("utf-8").strip()
        if not text:
            return []
        if text.startswith("["):
            parsed = json.loads(text)
            if not isinstance(parsed, list):
                raise ValueError("Top-level JSON array did not decode to a list")
            records: list[dict[str, Any]] = []
            for idx, item in enumerate(parsed):
                if not isinstance(item, dict):
                    raise ValueError(f"Record at index {idx} must be a JSON object")
                records.append(item)
            return records

        records = []
        for line_no, raw_line in enumerate(text.splitlines(), start=1):
            line = raw_line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if not isinstance(obj, dict):
                raise ValueError(f"Line {line_no} is not a JSON object")
            records.append(obj)
        return records

    @staticmethod
    def _is_null_like(value: Any) -> bool:
        """Return True if a field value is None or an empty/whitespace-only string."""
        if value is None:
            return True
        if isinstance(value, str) and value.strip() == "":
            return True
        return False

    def compute_null_ratios(self, raw_records: list[dict[str, Any]]) -> dict[str, float]:
        """Compute per-field null ratios across raw records."""
        total = len(raw_records)
        if total == 0:
            return {field: 0.0 for field in self.MONITORED_NULL_FIELDS}

        ratios: dict[str, float] = {}
        for field in self.MONITORED_NULL_FIELDS:
            null_count = sum(1 for rec in raw_records if self._is_null_like(rec.get(field)))
            ratios[field] = round(null_count / total, 6)
        return ratios

    def validate_records(
        self,
        raw_records: list[dict[str, Any]],
        batch_id: str,
        s3_bucket: str = "inline",
        s3_key: str = "inline",
    ) -> tuple[list[DocumentRecord], QualityReport]:
        """Validate schema, required fields, and null thresholds on a list of raw records."""
        total_records = len(raw_records)
        failure_reasons: list[str] = []

        if total_records < self.min_record_count:
            failure_reasons.append(
                f"Record count {total_records} is less than required minimum {self.min_record_count}"
            )

        null_ratios = self.compute_null_ratios(raw_records)
        for field, ratio in null_ratios.items():
            if ratio > self.max_null_ratio:
                failure_reasons.append(
                    f"Field '{field}' null ratio {ratio:.4f} exceeds max allowed {self.max_null_ratio:.4f}"
                )

        valid_records: list[DocumentRecord] = []
        invalid_count = 0

        for idx, raw_rec in enumerate(raw_records):
            missing = [f for f in self.REQUIRED_FIELDS if self._is_null_like(raw_rec.get(f))]
            if missing:
                invalid_count += 1
                failure_reasons.append(f"Record {idx} missing required fields: {missing}")
                continue

            enriched = dict(raw_rec)
            enriched["batch_id"] = batch_id
            try:
                doc = DocumentRecord.model_validate(enriched)
                valid_records.append(doc)
            except (ValidationError, ValueError) as exc:
                invalid_count += 1
                failure_reasons.append(f"Record {idx} failed schema validation: {exc}")

        if invalid_count > 0:
            failure_reasons.append(f"{invalid_count} of {total_records} records failed schema validation")

        passed = len(failure_reasons) == 0
        report = QualityReport(
            s3_bucket=s3_bucket,
            s3_key=s3_key,
            total_records=total_records,
            valid_records=len(valid_records),
            invalid_records=invalid_count,
            null_ratios=null_ratios,
            max_allowed_null_ratio=self.max_null_ratio,
            passed=passed,
            failure_reasons=failure_reasons,
        )
        return valid_records, report

    def validate_s3_object(
        self,
        bucket: str,
        key: str,
        batch_id: str,
    ) -> tuple[list[DocumentRecord], QualityReport]:
        """Fetch an object from S3, run schema and null-threshold checks, and raise DataQualityError on failure."""
        response = self._s3.get_object(Bucket=bucket, Key=key)
        raw_bytes = response["Body"].read()
        raw_records = self._parse_payload_bytes(raw_bytes)
        valid_records, report = self.validate_records(
            raw_records=raw_records,
            batch_id=batch_id,
            s3_bucket=bucket,
            s3_key=key,
        )
        if not report.passed:
            raise DataQualityError(
                f"Data quality check failed for s3://{bucket}/{key}: {'; '.join(report.failure_reasons)}",
                report=report,
            )
        return valid_records, report