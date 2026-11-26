"""Local Pipeline Simulator for environments without AWS/Snowflake/Java.

Replicates the exact transformation, join, revenue/order-count aggregation,
warehouse loading, and SQL reporting steps of the PySpark + Snowflake pipeline
using pandas and sqlite3. When PySpark & Java are available, the PySpark job
(`src/spark_jobs/ecommerce_etl.py`) can be used directly.
"""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

import pandas as pd

from config.pipeline_config import BASE_DIR, PipelineConfig
from src.ingestion.generate_sample_data import generate_all_datasets
from src.ingestion.s3_uploader import upload_raw_datasets
from src.lambda_fn.s3_trigger_handler import lambda_handler

FULFILLED_STATUSES = {"COMPLETED", "SHIPPED"}


def transform_and_aggregate_local(
    raw_batch_dir: Path,
    curated_csv_dir: Path,
    batch_date: str,
) -> dict[str, pd.DataFrame]:
    """Perform the same cleaning, joins, and aggregations as `ecommerce_etl.py`."""
    customers_df = pd.read_csv(raw_batch_dir / "customers" / "customers.csv", dtype=str)
    products_df = pd.read_csv(raw_batch_dir / "products" / "products.csv")
    orders_df = pd.read_csv(raw_batch_dir / "orders" / "orders.csv")

    # 1. Clean & deduplicate dimensions and orders
    dim_customers = (
        customers_df.dropna(subset=["customer_id"])
        .assign(
            customer_name=lambda d: d["customer_name"].astype(str).str.strip(),
            email=lambda d: d["email"].astype(str).str.strip().str.lower(),
            country=lambda d: d["country"].astype(str).str.strip(),
            city=lambda d: d["city"].astype(str).str.strip(),
            segment=lambda d: d["segment"].fillna("Consumer").astype(str).str.strip(),
        )
        .drop_duplicates(subset=["customer_id"])
    )

    dim_products = (
        products_df.dropna(subset=["product_id"])
        .loc[lambda d: d["unit_price"] >= 0]
        .assign(
            product_name=lambda d: d["product_name"].astype(str).str.strip(),
            category=lambda d: d["category"].astype(str).str.strip(),
            sub_category=lambda d: d["sub_category"].astype(str).str.strip(),
        )
        .drop_duplicates(subset=["product_id"])
    )

    cleaned_orders = (
        orders_df.dropna(subset=["order_id", "customer_id", "product_id"])
        .loc[lambda d: (d["quantity"] > 0) & (d["unit_price"] >= 0)]
        .assign(
            order_status=lambda d: d["order_status"].astype(str).str.strip().str.upper(),
            payment_method=lambda d: d["payment_method"].astype(str).str.strip(),
            discount_pct=lambda d: d["discount_pct"].fillna(0.0).astype(float),
        )
        .drop_duplicates(subset=["order_id"])
    )

    # 2. Join orders + customers + products
    joined = (
        cleaned_orders.merge(dim_customers, on="customer_id", how="inner")
        .merge(dim_products[["product_id", "product_name", "category", "sub_category", "unit_cost"]], on="product_id", how="inner")
    )

    joined["order_date"] = pd.to_datetime(joined["order_timestamp"]).dt.strftime("%Y-%m-%d")
    joined["gross_amount"] = (joined["quantity"] * joined["unit_price"]).round(2)
    joined["discount_amount"] = (joined["gross_amount"] * joined["discount_pct"]).round(2)
    is_fulfilled = joined["order_status"].isin(FULFILLED_STATUSES)
    joined["net_revenue"] = (joined["gross_amount"] - joined["discount_amount"]).where(is_fulfilled, 0.0).round(2)
    joined["total_cost"] = (joined["quantity"] * joined["unit_cost"]).where(is_fulfilled, 0.0).round(2)
    joined["profit_amount"] = (joined["net_revenue"] - joined["total_cost"]).round(2)
    joined["batch_date"] = batch_date

    fact_orders = joined[
        [
            "order_id",
            "customer_id",
            "customer_name",
            "country",
            "city",
            "segment",
            "product_id",
            "product_name",
            "category",
            "sub_category",
            "order_timestamp",
            "order_date",
            "quantity",
            "unit_price",
            "discount_pct",
            "gross_amount",
            "discount_amount",
            "net_revenue",
            "total_cost",
            "profit_amount",
            "order_status",
            "payment_method",
            "batch_date",
        ]
    ].rename(columns={"segment": "customer_segment"})

    # 3. Aggregate customer revenue & order counts
    fact_orders["is_fulfilled"] = fact_orders["order_status"].isin(FULFILLED_STATUSES).astype(int)
    fact_orders["fulfilled_revenue"] = fact_orders["net_revenue"].where(fact_orders["is_fulfilled"] == 1)

    agg_customer_revenue = (
        fact_orders.groupby(["customer_id", "customer_name", "country", "customer_segment"], as_index=False)
        .agg(
            total_order_count=("order_id", "count"),
            fulfilled_order_count=("is_fulfilled", "sum"),
            total_units_purchased=("quantity", "sum"),
            total_revenue=("net_revenue", "sum"),
            total_profit=("profit_amount", "sum"),
            avg_order_value=("fulfilled_revenue", "mean"),
            last_order_date=("order_date", "max"),
        )
        .assign(
            total_revenue=lambda d: d["total_revenue"].round(2),
            total_profit=lambda d: d["total_profit"].round(2),
            avg_order_value=lambda d: d["avg_order_value"].fillna(0.0).round(2),
        )
    )

    agg_daily_sales = (
        fact_orders.groupby(["order_date", "category"], as_index=False)
        .agg(
            order_count=("order_id", "count"),
            fulfilled_order_count=("is_fulfilled", "sum"),
            units_sold=("quantity", "sum"),
            gross_revenue=("gross_amount", "sum"),
            total_revenue=("net_revenue", "sum"),
            total_profit=("profit_amount", "sum"),
        )
        .assign(
            gross_revenue=lambda d: d["gross_revenue"].round(2),
            total_revenue=lambda d: d["total_revenue"].round(2),
            total_profit=lambda d: d["total_profit"].round(2),
        )
    )

    fact_orders = fact_orders.drop(columns=["is_fulfilled", "fulfilled_revenue"])

    outputs = {
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "fact_orders": fact_orders,
        "agg_customer_revenue": agg_customer_revenue,
        "agg_daily_sales": agg_daily_sales,
    }

    for name, df in outputs.items():
        target_dir = curated_csv_dir / name
        target_dir.mkdir(parents=True, exist_ok=True)
        df.to_csv(target_dir / f"{name}.csv", index=False)

    return outputs


def load_into_local_warehouse(outputs: dict[str, pd.DataFrame], db_path: Path) -> dict[str, int]:
    """Load curated DataFrames into a local SQLite warehouse mirroring Snowflake tables."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    table_map = {
        "dim_customers": "DIM_CUSTOMERS",
        "dim_products": "DIM_PRODUCTS",
        "fact_orders": "FACT_ORDERS",
        "agg_customer_revenue": "AGG_CUSTOMER_REVENUE",
        "agg_daily_sales": "AGG_DAILY_SALES",
    }
    row_counts: dict[str, int] = {}
    with closing(sqlite3.connect(db_path)) as conn:
        with conn:
            for key, table_name in table_map.items():
                df = outputs[key]
                df.to_sql(table_name, conn, if_exists="replace", index=False)
                row_counts[table_name] = len(df)
    return row_counts


def run_business_reports(
    db_path: Path, sql_file: Path, reports_output_dir: Path
) -> list[dict[str, Any]]:
    """Execute every SQL report in business_reports.sql and save results to CSV."""
    sql_text = sql_file.read_text(encoding="utf-8")
    sections = re.split(r"(?=--\s*REPORT\s+\d+:)", sql_text)
    report_results: list[dict[str, Any]] = []
    reports_output_dir.mkdir(parents=True, exist_ok=True)

    with closing(sqlite3.connect(db_path)) as conn:
        for section in sections:
            header_match = re.search(r"--\s*(REPORT\s+\d+:\s*[^\r\n]+)", section)
            if not header_match:
                continue
            title = header_match.group(1).strip()
            query_lines = [line for line in section.splitlines() if not line.strip().startswith("--")]
            query = "\n".join(query_lines).strip().rstrip(";")
            if not query:
                continue

            df = pd.read_sql_query(query, conn)
            slug = re.sub(r"[^a-z0-9]+", "_", title.lower()).strip("_")
            csv_path = reports_output_dir / f"{slug}.csv"
            df.to_csv(csv_path, index=False)
            report_results.append({"title": title, "csv_path": str(csv_path), "dataframe": df})

    return report_results


def execute_local_pipeline(
    batch_date: str = "2026-11-26",
    num_customers: int = 80,
    num_orders: int = 400,
    base_dir: Path | None = None,
) -> dict[str, Any]:
    """Run all 8 steps of the e-commerce data engineering pipeline locally."""
    config = PipelineConfig()
    root = base_dir or BASE_DIR
    raw_dir = root / "data" / "raw"
    datalake_dir = root / "local_datalake"
    output_dir = root / "output"

    # Step 1: Collect order, customer, and product datasets
    generated = generate_all_datasets(
        output_dir=raw_dir,
        num_customers=num_customers,
        num_orders=num_orders,
        batch_date=batch_date,
    )

    # Step 2: Upload raw data to S3 (local staging bucket)
    s3_event = upload_raw_datasets(
        source_dir=raw_dir,
        bucket=config.raw_s3_bucket,
        batch_date=batch_date,
        local_mode=True,
        local_datalake_dir=datalake_dir,
    )

    # Step 3: Trigger Lambda when new files arrive
    import os

    prev_mode = os.environ.get("SPARK_JOB_TRIGGER_MODE")
    prev_lake = os.environ.get("LOCAL_DATALAKE_DIR")
    os.environ["SPARK_JOB_TRIGGER_MODE"] = "local"
    os.environ["LOCAL_DATALAKE_DIR"] = str(datalake_dir)
    try:
        lambda_resp = lambda_handler({"Records": s3_event["Records"]})
    finally:
        if prev_mode is None:
            os.environ.pop("SPARK_JOB_TRIGGER_MODE", None)
        else:
            os.environ["SPARK_JOB_TRIGGER_MODE"] = prev_mode
        if prev_lake is None:
            os.environ.pop("LOCAL_DATALAKE_DIR", None)
        else:
            os.environ["LOCAL_DATALAKE_DIR"] = prev_lake

    lambda_body = json.loads(lambda_resp["body"])
    raw_batch_dir = datalake_dir / f"raw/batch_date={batch_date}"
    curated_csv_dir = datalake_dir / f"curated/batch_date={batch_date}/csv"

    # Steps 4-6: Process datasets, perform joins, calculate total revenue & order counts
    curated_dfs = transform_and_aggregate_local(raw_batch_dir, curated_csv_dir, batch_date)

    # Step 7: Load transformed data into Snowflake (local warehouse mirror)
    db_path = output_dir / "ecommerce_dw.sqlite"
    loaded_counts = load_into_local_warehouse(curated_dfs, db_path)

    # Step 8: Generate business reports using SQL
    reports = run_business_reports(
        db_path=db_path,
        sql_file=BASE_DIR / "sql" / "business_reports.sql",
        reports_output_dir=output_dir / "reports",
    )

    return {
        "generated_files": {k: str(v) for k, v in generated.items()},
        "uploaded_targets": s3_event["uploaded_targets"],
        "lambda_response": lambda_body,
        "loaded_table_counts": loaded_counts,
        "warehouse_db": str(db_path),
        "reports": reports,
    }
