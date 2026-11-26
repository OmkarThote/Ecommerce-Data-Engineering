"""Centralized pipeline configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration values for AWS, PySpark, Snowflake, and local simulation."""

    aws_region: str = os.getenv("AWS_REGION", "us-east-1")
    raw_s3_bucket: str = os.getenv("RAW_S3_BUCKET", "ecommerce-raw-data-bucket")
    curated_s3_bucket: str = os.getenv("CURATED_S3_BUCKET", "ecommerce-curated-data-bucket")
    spark_trigger_mode: str = os.getenv("SPARK_JOB_TRIGGER_MODE", "local")
    glue_job_name: str = os.getenv("GLUE_JOB_NAME", "ecommerce-order-etl-job")
    emr_application_id: str = os.getenv("EMR_APPLICATION_ID", "")
    emr_execution_role_arn: str = os.getenv("EMR_EXECUTION_ROLE_ARN", "")

    snowflake_account: str = os.getenv("SNOWFLAKE_ACCOUNT", "")
    snowflake_user: str = os.getenv("SNOWFLAKE_USER", "")
    snowflake_password: str = os.getenv("SNOWFLAKE_PASSWORD", "")
    snowflake_role: str = os.getenv("SNOWFLAKE_ROLE", "SYSADMIN")
    snowflake_warehouse: str = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
    snowflake_database: str = os.getenv("SNOWFLAKE_DATABASE", "ECOMMERCE_DW")
    snowflake_schema: str = os.getenv("SNOWFLAKE_SCHEMA", "ANALYTICS")
    snowflake_stage: str = os.getenv("SNOWFLAKE_STAGE", "ECOMMERCE_CURATED_STAGE")

    local_datalake_dir: Path = BASE_DIR / "local_datalake"
    raw_data_dir: Path = BASE_DIR / "data" / "raw"
    output_dir: Path = BASE_DIR / "output"

    required_datasets: tuple[str, ...] = ("orders", "customers", "products")
