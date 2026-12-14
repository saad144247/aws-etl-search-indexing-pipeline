"""AWS Glue PySpark transformation job: reads raw JSON/JSONL from S3, normalizes fields, and writes Parquet."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from typing import Any


def _compute_hash(record: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 content hash for a normalized document dictionary."""
    tags = sorted(record.get("tags") or [])
    canonical = "|".join(
        [
            str(record.get("document_id", "")).strip(),
            str(record.get("source_system", "")).strip(),
            str(record.get("title", "")).strip(),
            str(record.get("body_text", "")).strip(),
            str(record.get("category", "")).strip(),
            str(record.get("author", "")).strip(),
            ",".join(tags),
        ]
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def transform_raw_record(raw: dict[str, Any], batch_id: str) -> dict[str, Any]:
    """Normalize a raw ingested record into a curated analytical/search dictionary."""
    doc_id = str(raw["document_id"]).strip()
    source_system = str(raw["source_system"]).strip().lower()
    title = " ".join(str(raw["title"]).split())
    body_text = " ".join(str(raw["body_text"]).split())
    category = str(raw["category"]).strip().lower()
    author = " ".join(str(raw["author"]).split())

    raw_tags = raw.get("tags", [])
    if isinstance(raw_tags, str):
        stripped = raw_tags.strip()
        if stripped.startswith("["):
            parsed_tags = json.loads(stripped)
            tags = sorted({str(t).strip().lower() for t in parsed_tags if str(t).strip()})
        else:
            tags = sorted({t.strip().lower() for t in stripped.split(",") if t.strip()})
    elif isinstance(raw_tags, list):
        tags = sorted({str(t).strip().lower() for t in raw_tags if str(t).strip()})
    else:
        tags = []

    raw_ts = raw["source_ingested_at"]
    if isinstance(raw_ts, (int, float)):
        ingested_dt = datetime.fromtimestamp(float(raw_ts), tz=timezone.utc)
    else:
        iso_val = str(raw_ts).strip()
        if iso_val.endswith("Z"):
            iso_val = iso_val[:-1] + "+00:00"
        parsed_dt = datetime.fromisoformat(iso_val)
        ingested_dt = (
            parsed_dt.replace(tzinfo=timezone.utc)
            if parsed_dt.tzinfo is None
            else parsed_dt.astimezone(timezone.utc)
        )

    word_count = len(body_text.split())
    processed_at = datetime.now(timezone.utc).isoformat()

    curated: dict[str, Any] = {
        "document_id": doc_id,
        "source_system": source_system,
        "title": title,
        "body_text": body_text,
        "category": category,
        "author": author,
        "tags": tags,
        "word_count": word_count,
        "source_ingested_at": ingested_dt.isoformat(),
        "processed_at": processed_at,
        "batch_id": batch_id,
    }
    curated["content_hash"] = _compute_hash(curated)
    return curated


def run_glue_spark_job(
    input_s3_path: str,
    output_s3_path: str,
    batch_id: str,
    job_name: str = "etl-transform-records-glue-job",
) -> int:
    """Execute the PySpark Glue transformation and write curated Parquet output to S3."""
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, current_timestamp, lit, lower, size, split, trim

    spark = (
        SparkSession.builder.appName(job_name)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )

    try:
        raw_df = spark.read.option("multiLine", "false").json(input_s3_path)
        transformed_df = (
            raw_df.filter(
                col("document_id").isNotNull()
                & col("title").isNotNull()
                & col("body_text").isNotNull()
            )
            .withColumn("document_id", trim(col("document_id")))
            .withColumn("source_system", lower(trim(col("source_system"))))
            .withColumn("title", trim(col("title")))
            .withColumn("body_text", trim(col("body_text")))
            .withColumn("category", lower(trim(col("category"))))
            .withColumn("author", trim(col("author")))
            .withColumn("word_count", size(split(col("body_text"), r"\s+")))
            .withColumn("batch_id", lit(batch_id))
            .withColumn("processed_at", current_timestamp())
            .dropDuplicates(["document_id"])
        )

        count = transformed_df.count()
        transformed_df.write.mode("overwrite").parquet(output_s3_path)
        return count
    finally:
        spark.stop()


def parse_args(argv: list[str]) -> argparse.Namespace:
    """Parse AWS Glue job arguments (supporting both --KEY and --JOB_NAME Glue conventions)."""
    parser = argparse.ArgumentParser(description="AWS Glue Transformation Job")
    parser.add_argument("--JOB_NAME", dest="job_name", default="etl-transform-records-glue-job")
    parser.add_argument("--INPUT_S3_PATH", dest="input_s3_path", required=True)
    parser.add_argument("--OUTPUT_S3_PATH", dest="output_s3_path", required=True)
    parser.add_argument("--BATCH_ID", dest="batch_id", required=True)
    args, _ = parser.parse_known_args(argv)
    return args


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for AWS Glue execution."""
    parsed = parse_args(sys.argv[1:] if argv is None else argv)
    return run_glue_spark_job(
        input_s3_path=parsed.input_s3_path,
        output_s3_path=parsed.output_s3_path,
        batch_id=parsed.batch_id,
        job_name=parsed.job_name,
    )


if __name__ == "__main__":
    raise SystemExit(main())