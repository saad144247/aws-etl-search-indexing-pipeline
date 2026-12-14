"""Configuration package for the AWS ETL/ELT Data Ingestion & Search Indexing Pipeline."""

from config.pipeline_config import PipelineConfig, get_config

__all__ = ["PipelineConfig", "get_config"]