"""Unit and end-to-end integration tests for the E-Commerce Data Pipeline."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from src.ingestion.generate_sample_data import generate_all_datasets, write_csv
from src.ingestion.s3_uploader import build_s3_key, upload_raw_datasets
from src.lambda_fn.s3_trigger_handler import lambda_handler, parse_s3_record
from src.local_runner.simulator import execute_local_pipeline, transform_and_aggregate_local


class TestEcommercePipeline(unittest.TestCase):
    """Verify ingestion, S3 event parsing, Lambda readiness checks, ETL joins/math, and SQL reports."""

    def test_parse_s3_record_valid_and_invalid(self) -> None:
        record = {
            "s3": {
                "bucket": {"name": "ecommerce-raw-data-bucket"},
                "object": {"key": "raw/batch_date=2026-11-26/orders/orders.csv"},
            }
        }
        bucket, key, batch_date, dataset = parse_s3_record(record)
        self.assertEqual(bucket, "ecommerce-raw-data-bucket")
        self.assertEqual(key, "raw/batch_date=2026-11-26/orders/orders.csv")
        self.assertEqual(batch_date, "2026-11-26")
        self.assertEqual(dataset, "orders")

        bad_record = {
            "s3": {
                "bucket": {"name": "ecommerce-raw-data-bucket"},
                "object": {"key": "raw/unknown/file.txt"},
            }
        }
        with self.assertRaises(ValueError):
            parse_s3_record(bad_record)

    def test_lambda_waits_until_all_three_datasets_arrive(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_src"
            datalake = tmp_path / "local_datalake"
            generate_all_datasets(output_dir=raw_dir, num_customers=5, num_orders=10, batch_date="2026-11-26")

            # Stage only orders.csv -> Lambda should wait
            orders_target = datalake / build_s3_key("orders", "2026-11-26", "orders.csv")
            orders_target.parent.mkdir(parents=True, exist_ok=True)
            orders_target.write_bytes((raw_dir / "orders.csv").read_bytes())

            prev_mode = os.environ.get("SPARK_JOB_TRIGGER_MODE")
            prev_lake = os.environ.get("LOCAL_DATALAKE_DIR")
            os.environ["SPARK_JOB_TRIGGER_MODE"] = "local"
            os.environ["LOCAL_DATALAKE_DIR"] = str(datalake)
            try:
                partial_event = {
                    "Records": [
                        {
                            "s3": {
                                "bucket": {"name": "ecommerce-raw-data-bucket"},
                                "object": {"key": "raw/batch_date=2026-11-26/orders/orders.csv"},
                            }
                        }
                    ]
                }
                partial_resp = json.loads(lambda_handler(partial_event)["body"])
                self.assertEqual(partial_resp["triggered_jobs"], [])
                self.assertEqual(partial_resp["waiting_batches"], ["2026-11-26"])

                # Now upload all 3 datasets -> Lambda should trigger
                full_event = upload_raw_datasets(
                    source_dir=raw_dir,
                    bucket="ecommerce-raw-data-bucket",
                    batch_date="2026-11-26",
                    local_mode=True,
                    local_datalake_dir=datalake,
                )
                full_resp = json.loads(lambda_handler({"Records": full_event["Records"]})["body"])
                self.assertEqual(len(full_resp["triggered_jobs"]), 1)
                self.assertEqual(full_resp["waiting_batches"], [])
            finally:
                if prev_mode is None:
                    os.environ.pop("SPARK_JOB_TRIGGER_MODE", None)
                else:
                    os.environ["SPARK_JOB_TRIGGER_MODE"] = prev_mode
                if prev_lake is None:
                    os.environ.pop("LOCAL_DATALAKE_DIR", None)
                else:
                    os.environ["LOCAL_DATALAKE_DIR"] = prev_lake

    def test_etl_joins_deduplication_and_revenue_calculations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            batch_dir = root / "raw" / "batch_date=2026-11-26"
            curated_dir = root / "curated"

            write_csv(
                batch_dir / "customers" / "customers.csv",
                ["customer_id", "customer_name", "email", "country", "city", "segment", "signup_date"],
                [
                    {
                        "customer_id": "CUST-0001",
                        "customer_name": " Alice Smith ",
                        "email": "ALICE@EXAMPLE.COM",
                        "country": "United States",
                        "city": "Seattle",
                        "segment": "VIP",
                        "signup_date": "2025-01-10",
                    }
                ],
            )
            write_csv(
                batch_dir / "products" / "products.csv",
                ["product_id", "product_name", "category", "sub_category", "unit_price", "unit_cost"],
                [
                    {
                        "product_id": "PROD-1001",
                        "product_name": "Headphones",
                        "category": "Electronics",
                        "sub_category": "Audio",
                        "unit_price": "100.00",
                        "unit_cost": "40.00",
                    }
                ],
            )
            write_csv(
                batch_dir / "orders" / "orders.csv",
                [
                    "order_id",
                    "customer_id",
                    "product_id",
                    "order_timestamp",
                    "quantity",
                    "unit_price",
                    "discount_pct",
                    "order_status",
                    "payment_method",
                ],
                [
                    # Fulfilled order: 2 * 100 * (1 - 0.10) = 180.00 revenue, cost = 80.00, profit = 100.00
                    {
                        "order_id": "ORD-1",
                        "customer_id": "CUST-0001",
                        "product_id": "PROD-1001",
                        "order_timestamp": "2026-11-26 10:00:00",
                        "quantity": "2",
                        "unit_price": "100.00",
                        "discount_pct": "0.10",
                        "order_status": "completed",
                        "payment_method": "Credit Card",
                    },
                    # Duplicate of ORD-1 (should be deduplicated)
                    {
                        "order_id": "ORD-1",
                        "customer_id": "CUST-0001",
                        "product_id": "PROD-1001",
                        "order_timestamp": "2026-11-26 10:00:00",
                        "quantity": "2",
                        "unit_price": "100.00",
                        "discount_pct": "0.10",
                        "order_status": "completed",
                        "payment_method": "Credit Card",
                    },
                    # Cancelled order: counted in total_order_count, 0.00 net_revenue
                    {
                        "order_id": "ORD-2",
                        "customer_id": "CUST-0001",
                        "product_id": "PROD-1001",
                        "order_timestamp": "2026-11-26 12:00:00",
                        "quantity": "1",
                        "unit_price": "100.00",
                        "discount_pct": "0.00",
                        "order_status": "CANCELLED",
                        "payment_method": "UPI",
                    },
                ],
            )

            outputs = transform_and_aggregate_local(batch_dir, curated_dir, "2026-11-26")
            fact = outputs["fact_orders"]
            cust_agg = outputs["agg_customer_revenue"]

            self.assertEqual(len(fact), 2)
            self.assertEqual(fact.iloc[0]["customer_name"], "Alice Smith")
            self.assertEqual(float(cust_agg.iloc[0]["total_revenue"]), 180.00)
            self.assertEqual(float(cust_agg.iloc[0]["total_profit"]), 100.00)
            self.assertEqual(int(cust_agg.iloc[0]["total_order_count"]), 2)
            self.assertEqual(int(cust_agg.iloc[0]["fulfilled_order_count"]), 1)

    def test_end_to_end_local_pipeline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = execute_local_pipeline(
                batch_date="2026-11-26",
                num_customers=20,
                num_orders=60,
                base_dir=Path(tmp),
            )
            self.assertEqual(result["loaded_table_counts"]["DIM_CUSTOMERS"], 20)
            self.assertEqual(result["loaded_table_counts"]["DIM_PRODUCTS"], 12)
            self.assertEqual(result["loaded_table_counts"]["FACT_ORDERS"], 60)
            self.assertEqual(len(result["reports"]), 6)
            for report in result["reports"]:
                self.assertTrue(Path(report["csv_path"]).exists())
                self.assertGreater(len(report["dataframe"]), 0)


if __name__ == "__main__":
    unittest.main()
