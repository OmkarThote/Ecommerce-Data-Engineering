"""Upload raw e-commerce CSV datasets to Amazon S3 (or local S3 staging mirror)."""

from __future__ import annotations

import argparse
import shutil
from datetime import date
from pathlib import Path
from typing import Any

from config.pipeline_config import PipelineConfig


def build_s3_key(dataset_name: str, batch_date: str, filename: str) -> str:
    """Build partitioned S3 object key: raw/batch_date=YYYY-MM-DD/<dataset>/<file>."""
    return f"raw/batch_date={batch_date}/{dataset_name}/{filename}"


def build_s3_event_record(bucket: str, key: str, size_bytes: int) -> dict[str, Any]:
    """Construct a standard AWS S3 ObjectCreated:Put event payload."""
    return {
        "eventVersion": "2.1",
        "eventSource": "aws:s3",
        "awsRegion": "us-east-1",
        "eventName": "ObjectCreated:Put",
        "s3": {
            "bucket": {"name": bucket},
            "object": {"key": key, "size": size_bytes},
        },
    }


def upload_raw_datasets(
    source_dir: Path,
    bucket: str,
    batch_date: str,
    local_mode: bool = False,
    local_datalake_dir: Path | None = None,
) -> dict[str, Any]:
    """Upload customers.csv, products.csv, and orders.csv to S3 or local staging.

    Returns a standard S3 Event notification dictionary containing one record
    per uploaded file, ready to pass to the Lambda trigger handler.
    """
    config = PipelineConfig()
    datalake_root = local_datalake_dir or config.local_datalake_dir
    records: list[dict[str, Any]] = []
    uploaded_targets: list[str] = []

    s3_client = None
    if not local_mode:
        import boto3  # Imported lazily so local mode works without boto3 installed

        s3_client = boto3.client("s3", region_name=config.aws_region)

    for dataset in config.required_datasets:
        local_file = source_dir / f"{dataset}.csv"
        if not local_file.exists():
            raise FileNotFoundError(f"Expected raw dataset file not found: {local_file}")

        key = build_s3_key(dataset, batch_date, local_file.name)
        size_bytes = local_file.stat().st_size

        if local_mode:
            target_path = datalake_root / key
            target_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(local_file, target_path)
            uploaded_targets.append(str(target_path))
        else:
            assert s3_client is not None
            s3_client.upload_file(str(local_file), bucket, key)
            uploaded_targets.append(f"s3://{bucket}/{key}")

        records.append(build_s3_event_record(bucket, key, size_bytes))

    return {"Records": records, "uploaded_targets": uploaded_targets}


def main() -> None:
    config = PipelineConfig()
    parser = argparse.ArgumentParser(description="Upload raw e-commerce files to S3.")
    parser.add_argument("--source-dir", type=Path, default=config.raw_data_dir)
    parser.add_argument("--bucket", type=str, default=config.raw_s3_bucket)
    parser.add_argument("--batch-date", type=str, default=date.today().isoformat())
    parser.add_argument("--local", action="store_true", help="Stage files to local_datalake instead of AWS S3.")
    args = parser.parse_args()

    result = upload_raw_datasets(
        source_dir=args.source_dir,
        bucket=args.bucket,
        batch_date=args.batch_date,
        local_mode=args.local,
    )
    for target in result["uploaded_targets"]:
        print(f"Uploaded: {target}")


if __name__ == "__main__":
    main()
