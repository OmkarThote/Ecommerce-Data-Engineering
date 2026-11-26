"""AWS Lambda function triggered by S3 ObjectCreated events on the raw bucket.

Workflow:
1. Parse incoming S3 event records and extract batch_date and dataset name.
2. Check if all required datasets (orders, customers, products) exist for that batch_date.
3. Once the batch is complete, trigger the PySpark ETL job via AWS Glue, EMR Serverless,
   or local execution mode.
"""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any
from urllib.parse import unquote_plus

from config.pipeline_config import BASE_DIR, PipelineConfig

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

KEY_PATTERN = re.compile(
    r"^raw/batch_date=(?P<batch_date>\d{4}-\d{2}-\d{2})/(?P<dataset>orders|customers|products)/[^/]+\.csv$"
)


def parse_s3_record(record: dict[str, Any]) -> tuple[str, str, str, str]:
    """Extract (bucket, key, batch_date, dataset) from an S3 event record."""
    bucket = record["s3"]["bucket"]["name"]
    key = unquote_plus(record["s3"]["object"]["key"])
    match = KEY_PATTERN.match(key)
    if not match:
        raise ValueError(f"Unsupported S3 key format: {key}")
    return bucket, key, match.group("batch_date"), match.group("dataset")


def check_batch_ready_s3(bucket: str, batch_date: str, required_datasets: tuple[str, ...], region: str) -> bool:
    """Verify via S3 ListObjectsV2 that all required dataset prefixes contain at least one CSV."""
    import boto3

    s3_client = boto3.client("s3", region_name=region)
    for dataset in required_datasets:
        prefix = f"raw/batch_date={batch_date}/{dataset}/"
        resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        if resp.get("KeyCount", 0) == 0:
            return False
    return True


def check_batch_ready_local(
    datalake_dir: Path, batch_date: str, required_datasets: tuple[str, ...]
) -> bool:
    """Verify in local_datalake that all required dataset folders contain CSV files."""
    for dataset in required_datasets:
        folder = datalake_dir / f"raw/batch_date={batch_date}/{dataset}"
        if not folder.exists() or not any(folder.glob("*.csv")):
            return False
    return True


def trigger_spark_etl(
    bucket: str,
    batch_date: str,
    curated_bucket: str,
    mode: str,
    datalake_dir: Path | None = None,
) -> dict[str, Any]:
    """Dispatch the PySpark ETL job in Glue, EMR Serverless, or local mode."""
    raw_uri = f"s3://{bucket}/raw/batch_date={batch_date}"
    curated_uri = f"s3://{curated_bucket}/curated/batch_date={batch_date}"

    if mode == "glue":
        import boto3

        glue = boto3.client("glue", region_name=os.getenv("AWS_REGION", "us-east-1"))
        job_name = os.getenv("GLUE_JOB_NAME", "ecommerce-order-etl-job")
        response = glue.start_job_run(
            JobName=job_name,
            Arguments={
                "--batch_date": batch_date,
                "--raw_path": raw_uri,
                "--curated_path": curated_uri,
            },
        )
        return {"dispatcher": "aws_glue", "job_run_id": response["JobRunId"], "batch_date": batch_date}

    if mode == "emr_serverless":
        import boto3

        emr = boto3.client("emr-serverless", region_name=os.getenv("AWS_REGION", "us-east-1"))
        response = emr.start_job_run(
            applicationId=os.environ["EMR_APPLICATION_ID"],
            executionRoleArn=os.environ["EMR_EXECUTION_ROLE_ARN"],
            name=f"ecommerce-etl-{batch_date}",
            jobDriver={
                "sparkSubmit": {
                    "entryPoint": f"s3://{curated_bucket}/scripts/ecommerce_etl.py",
                    "entryPointArguments": [
                        "--batch-date",
                        batch_date,
                        "--raw-path",
                        raw_uri,
                        "--curated-path",
                        curated_uri,
                    ],
                }
            },
        )
        return {"dispatcher": "emr_serverless", "job_run_id": response["jobRunId"], "batch_date": batch_date}

    # Local mode: invoke spark_jobs/ecommerce_etl.py if Spark is installed, otherwise return dispatch metadata
    config = PipelineConfig()
    root = datalake_dir or config.local_datalake_dir
    local_raw = root / f"raw/batch_date={batch_date}"
    local_curated = root / f"curated/batch_date={batch_date}"

    if os.getenv("LAMBDA_EXECUTE_SUBPROCESS", "false").lower() == "true":
        script_path = BASE_DIR / "src" / "spark_jobs" / "ecommerce_etl.py"
        cmd = [
            sys.executable,
            str(script_path),
            "--batch-date",
            batch_date,
            "--raw-path",
            str(local_raw),
            "--curated-path",
            str(local_curated),
        ]
        proc = subprocess.run(cmd, check=True, capture_output=True, text=True)
        return {
            "dispatcher": "local_subprocess",
            "batch_date": batch_date,
            "stdout": proc.stdout,
        }

    return {
        "dispatcher": "local_ready",
        "batch_date": batch_date,
        "raw_path": str(local_raw),
        "curated_path": str(local_curated),
    }


def lambda_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """AWS Lambda entry point for S3 upload notifications."""
    config = PipelineConfig()
    mode = os.getenv("SPARK_JOB_TRIGGER_MODE", config.spark_trigger_mode)
    datalake_dir = Path(os.getenv("LOCAL_DATALAKE_DIR", str(config.local_datalake_dir)))

    processed_batches: dict[str, str] = {}
    ignored_keys: list[str] = []

    for record in event.get("Records", []):
        try:
            bucket, key, batch_date, dataset = parse_s3_record(record)
            logger.info("Received S3 event for dataset=%s batch_date=%s key=%s", dataset, batch_date, key)
            processed_batches[batch_date] = bucket
        except ValueError as exc:
            logger.warning("Ignoring S3 record: %s", exc)
            ignored_keys.append(str(record.get("s3", {}).get("object", {}).get("key", "")))

    triggered_jobs: list[dict[str, Any]] = []
    waiting_batches: list[str] = []

    for batch_date, bucket in processed_batches.items():
        if mode == "local":
            ready = check_batch_ready_local(datalake_dir, batch_date, config.required_datasets)
        else:
            ready = check_batch_ready_s3(bucket, batch_date, config.required_datasets, config.aws_region)

        if ready:
            job_info = trigger_spark_etl(
                bucket=bucket,
                batch_date=batch_date,
                curated_bucket=config.curated_s3_bucket,
                mode=mode,
                datalake_dir=datalake_dir,
            )
            triggered_jobs.append(job_info)
        else:
            waiting_batches.append(batch_date)

    body = {
        "status": "ok",
        "triggered_jobs": triggered_jobs,
        "waiting_batches": waiting_batches,
        "ignored_keys": ignored_keys,
    }
    return {"statusCode": 200, "body": json.dumps(body)}
