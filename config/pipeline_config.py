"""Typed runtime configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional

from dotenv import load_dotenv


def _parse_bool(value: Optional[str], default: bool) -> bool:
    """Parse boolean environment flags safely."""
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean environment value: {value!r}")


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable runtime settings for S3, Glue, Step Functions, PostgreSQL, DynamoDB, and OpenSearch."""

    pipeline_env: str
    aws_region: str
    aws_access_key_id: Optional[str]
    aws_secret_access_key: Optional[str]
    aws_endpoint_url: Optional[str]

    raw_s3_bucket: str
    raw_s3_prefix: str
    curated_s3_bucket: str
    curated_s3_prefix: str
    dlq_s3_bucket: str
    dlq_s3_prefix: str

    glue_job_name: str
    step_function_arn: str

    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    postgres_sslmode: str

    dynamodb_table_name: str
    dynamodb_max_retries: int

    opensearch_endpoint: str
    opensearch_index_name: str
    opensearch_username: Optional[str]
    opensearch_password: Optional[str]
    opensearch_verify_ssl: bool
    opensearch_bulk_size: int
    opensearch_max_retries: int

    max_null_ratio: float
    min_record_count: int

    def postgres_dsn(self) -> str:
        """Build a PostgreSQL connection DSN string."""
        return (
            f"host={self.postgres_host} "
            f"port={self.postgres_port} "
            f"dbname={self.postgres_db} "
            f"user={self.postgres_user} "
            f"password={self.postgres_password} "
            f"sslmode={self.postgres_sslmode}"
        )

    def boto3_client_kwargs(self) -> dict[str, str]:
        """Return common keyword arguments for boto3 clients."""
        kwargs: dict[str, str] = {"region_name": self.aws_region}
        if self.aws_access_key_id:
            kwargs["aws_access_key_id"] = self.aws_access_key_id
        if self.aws_secret_access_key:
            kwargs["aws_secret_access_key"] = self.aws_secret_access_key
        if self.aws_endpoint_url:
            kwargs["endpoint_url"] = self.aws_endpoint_url
        return kwargs


def get_config(env_file: Optional[str] = None) -> PipelineConfig:
    """Load and validate configuration from environment variables."""
    if env_file:
        load_dotenv(env_file, override=False)
    else:
        load_dotenv(override=False)

    max_null_ratio = float(os.getenv("MAX_NULL_RATIO", "0.10"))
    if not 0.0 <= max_null_ratio <= 1.0:
        raise ValueError(f"MAX_NULL_RATIO must be between 0.0 and 1.0, got {max_null_ratio}")

    min_record_count = int(os.getenv("MIN_RECORD_COUNT", "1"))
    if min_record_count < 0:
        raise ValueError(f"MIN_RECORD_COUNT must be non-negative, got {min_record_count}")

    postgres_port = int(os.getenv("POSTGRES_PORT", "5432"))
    if not 1 <= postgres_port <= 65535:
        raise ValueError(f"POSTGRES_PORT out of valid range: {postgres_port}")

    opensearch_bulk_size = int(os.getenv("OPENSEARCH_BULK_SIZE", "500"))
    if opensearch_bulk_size < 1:
        raise ValueError(f"OPENSEARCH_BULK_SIZE must be >= 1, got {opensearch_bulk_size}")

    opensearch_max_retries = int(os.getenv("OPENSEARCH_MAX_RETRIES", "3"))
    if opensearch_max_retries < 0:
        raise ValueError(f"OPENSEARCH_MAX_RETRIES must be >= 0, got {opensearch_max_retries}")

    dynamodb_max_retries = int(os.getenv("DYNAMODB_MAX_RETRIES", "4"))
    if dynamodb_max_retries < 0:
        raise ValueError(f"DYNAMODB_MAX_RETRIES must be >= 0, got {dynamodb_max_retries}")

    endpoint_raw = os.getenv("AWS_ENDPOINT_URL", "").strip()
    aws_endpoint_url = endpoint_raw if endpoint_raw else None

    os_user_raw = os.getenv("OPENSEARCH_USERNAME", "").strip()
    os_pass_raw = os.getenv("OPENSEARCH_PASSWORD", "").strip()

    return PipelineConfig(
        pipeline_env=os.getenv("PIPELINE_ENV", "local").strip(),
        aws_region=os.getenv("AWS_REGION", "us-east-1").strip(),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "").strip() or None,
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "").strip() or None,
        aws_endpoint_url=aws_endpoint_url,
        raw_s3_bucket=os.getenv("RAW_S3_BUCKET", "company-raw-data-lake").strip(),
        raw_s3_prefix=os.getenv("RAW_S3_PREFIX", "incoming/documents").strip().strip("/"),
        curated_s3_bucket=os.getenv("CURATED_S3_BUCKET", "company-curated-data-lake").strip(),
        curated_s3_prefix=os.getenv("CURATED_S3_PREFIX", "curated/documents").strip().strip("/"),
        dlq_s3_bucket=os.getenv("DLQ_S3_BUCKET", "company-dlq-data-lake").strip(),
        dlq_s3_prefix=os.getenv("DLQ_S3_PREFIX", "dead-letter/opensearch").strip().strip("/"),
        glue_job_name=os.getenv("GLUE_JOB_NAME", "etl-transform-records-glue-job").strip(),
        step_function_arn=os.getenv(
            "STEP_FUNCTION_ARN",
            "arn:aws:states:us-east-1:123456789012:stateMachine:etl-search-indexing-sm",
        ).strip(),
        postgres_host=os.getenv("POSTGRES_HOST", "localhost").strip(),
        postgres_port=postgres_port,
        postgres_db=os.getenv("POSTGRES_DB", "analytics_dw").strip(),
        postgres_user=os.getenv("POSTGRES_USER", "etl_user").strip(),
        postgres_password=os.getenv("POSTGRES_PASSWORD", "etl_password").strip(),
        postgres_sslmode=os.getenv("POSTGRES_SSLMODE", "disable").strip(),
        dynamodb_table_name=os.getenv("DYNAMODB_TABLE_NAME", "searchable_documents_meta").strip(),
        dynamodb_max_retries=dynamodb_max_retries,
        opensearch_endpoint=os.getenv("OPENSEARCH_ENDPOINT", "https://localhost:9200").strip(),
        opensearch_index_name=os.getenv("OPENSEARCH_INDEX_NAME", "documents-search-v1").strip(),
        opensearch_username=os_user_raw or None,
        opensearch_password=os_pass_raw or None,
        opensearch_verify_ssl=_parse_bool(os.getenv("OPENSEARCH_VERIFY_SSL"), default=False),
        opensearch_bulk_size=opensearch_bulk_size,
        opensearch_max_retries=opensearch_max_retries,
        max_null_ratio=max_null_ratio,
        min_record_count=min_record_count,
    )