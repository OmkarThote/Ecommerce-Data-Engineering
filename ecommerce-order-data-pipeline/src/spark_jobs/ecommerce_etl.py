"""PySpark ETL Job: End-to-End E-Commerce Order Data Pipeline.

Steps performed:
1. Read raw orders, customers, and products CSV files with explicit schemas.
2. Clean, trim, normalize casing, and deduplicate records.
3. Join orders with customers (customer_id) and products (product_id).
4. Compute line-level gross_amount, discount_amount, net_revenue, and profit_margin.
5. Aggregate total_revenue, order_count, and average_order_value by customer and by date/category.
6. Write curated dimensional, fact, and aggregate datasets as Parquet & CSV for Snowflake ingestion.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("signup_date", DateType(), True),
    ]
)

PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("sub_category", StringType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("unit_cost", DoubleType(), True),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("order_timestamp", TimestampType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount_pct", DoubleType(), True),
        StructField("order_status", StringType(), True),
        StructField("payment_method", StringType(), True),
    ]
)


def create_spark_session(app_name: str = "EcommerceOrderDataPipeline") -> SparkSession:
    """Create or retrieve a configured SparkSession."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def clean_customers(df: DataFrame) -> DataFrame:
    """Trim whitespace, normalize email, and deduplicate customer records."""
    return (
        df.filter(F.col("customer_id").isNotNull())
        .withColumn("customer_name", F.trim(F.col("customer_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("country", F.trim(F.col("country")))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("segment", F.coalesce(F.trim(F.col("segment")), F.lit("Consumer")))
        .dropDuplicates(["customer_id"])
    )


def clean_products(df: DataFrame) -> DataFrame:
    """Normalize product attributes and filter invalid prices."""
    return (
        df.filter(F.col("product_id").isNotNull() & (F.col("unit_price") >= 0))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("sub_category", F.trim(F.col("sub_category")))
        .dropDuplicates(["product_id"])
    )


def clean_orders(df: DataFrame) -> DataFrame:
    """Deduplicate orders, normalize order_status, and validate numeric bounds."""
    return (
        df.filter(
            F.col("order_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("product_id").isNotNull()
            & (F.col("quantity") > 0)
            & (F.col("unit_price") >= 0)
        )
        .withColumn("order_status", F.upper(F.trim(F.col("order_status"))))
        .withColumn("payment_method", F.trim(F.col("payment_method")))
        .withColumn("discount_pct", F.coalesce(F.col("discount_pct"), F.lit(0.0)))
        .dropDuplicates(["order_id"])
    )


def enrich_orders(
    orders_df: DataFrame, customers_df: DataFrame, products_df: DataFrame, batch_date: str
) -> DataFrame:
    """Join orders with customers & products and calculate revenue and profit metrics."""
    joined = (
        orders_df.alias("o")
        .join(customers_df.alias("c"), on="customer_id", how="inner")
        .join(products_df.alias("p"), on="product_id", how="inner")
    )

    gross_amount = F.round(F.col("o.quantity") * F.col("o.unit_price"), 2)
    discount_amount = F.round(gross_amount * F.col("o.discount_pct"), 2)
    net_revenue = F.when(
        F.col("o.order_status").isin("COMPLETED", "SHIPPED"),
        F.round(gross_amount - discount_amount, 2),
    ).otherwise(F.lit(0.0))
    total_cost = F.when(
        F.col("o.order_status").isin("COMPLETED", "SHIPPED"),
        F.round(F.col("o.quantity") * F.col("p.unit_cost"), 2),
    ).otherwise(F.lit(0.0))

    return joined.select(
        F.col("o.order_id"),
        F.col("o.customer_id"),
        F.col("c.customer_name"),
        F.col("c.country"),
        F.col("c.city"),
        F.col("c.segment").alias("customer_segment"),
        F.col("o.product_id"),
        F.col("p.product_name"),
        F.col("p.category"),
        F.col("p.sub_category"),
        F.col("o.order_timestamp"),
        F.to_date(F.col("o.order_timestamp")).alias("order_date"),
        F.col("o.quantity"),
        F.col("o.unit_price"),
        F.col("o.discount_pct"),
        gross_amount.alias("gross_amount"),
        discount_amount.alias("discount_amount"),
        net_revenue.alias("net_revenue"),
        total_cost.alias("total_cost"),
        F.round(net_revenue - total_cost, 2).alias("profit_amount"),
        F.col("o.order_status"),
        F.col("o.payment_method"),
        F.lit(batch_date).alias("batch_date"),
    )


def build_customer_revenue_summary(fact_orders: DataFrame) -> DataFrame:
    """Aggregate total revenue, total orders, and active orders per customer."""
    return fact_orders.groupBy(
        "customer_id", "customer_name", "country", "customer_segment"
    ).agg(
        F.count("order_id").alias("total_order_count"),
        F.sum(F.when(F.col("order_status").isin("COMPLETED", "SHIPPED"), 1).otherwise(0)).alias(
            "fulfilled_order_count"
        ),
        F.sum("quantity").alias("total_units_purchased"),
        F.round(F.sum("net_revenue"), 2).alias("total_revenue"),
        F.round(F.sum("profit_amount"), 2).alias("total_profit"),
        F.round(
            F.avg(F.when(F.col("order_status").isin("COMPLETED", "SHIPPED"), F.col("net_revenue"))),
            2,
        ).alias("avg_order_value"),
        F.max("order_date").alias("last_order_date"),
    )


def build_daily_sales_summary(fact_orders: DataFrame) -> DataFrame:
    """Aggregate daily revenue, units sold, and order counts by category."""
    return fact_orders.groupBy("order_date", "category").agg(
        F.count("order_id").alias("order_count"),
        F.sum(F.when(F.col("order_status").isin("COMPLETED", "SHIPPED"), 1).otherwise(0)).alias(
            "fulfilled_order_count"
        ),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("gross_amount"), 2).alias("gross_revenue"),
        F.round(F.sum("net_revenue"), 2).alias("total_revenue"),
        F.round(F.sum("profit_amount"), 2).alias("total_profit"),
    )


def write_outputs(datasets: dict[str, DataFrame], curated_path: str) -> None:
    """Write curated DataFrames in both Parquet (columnar) and CSV (Snowflake stage) formats."""
    base = curated_path.rstrip("/")
    for name, df in datasets.items():
        df.write.mode("overwrite").parquet(f"{base}/parquet/{name}")
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{base}/csv/{name}")


def run_etl(spark: SparkSession, raw_path: str, curated_path: str, batch_date: str) -> None:
    """Execute the full PySpark ETL pipeline for a single batch_date."""
    raw_base = raw_path.rstrip("/")

    customers_raw = spark.read.option("header", True).schema(CUSTOMERS_SCHEMA).csv(f"{raw_base}/customers/*.csv")
    products_raw = spark.read.option("header", True).schema(PRODUCTS_SCHEMA).csv(f"{raw_base}/products/*.csv")
    orders_raw = spark.read.option("header", True).schema(ORDERS_SCHEMA).csv(f"{raw_base}/orders/*.csv")

    dim_customers = clean_customers(customers_raw)
    dim_products = clean_products(products_raw)
    cleaned_orders = clean_orders(orders_raw)

    fact_orders = enrich_orders(cleaned_orders, dim_customers, dim_products, batch_date)
    agg_customer_revenue = build_customer_revenue_summary(fact_orders)
    agg_daily_sales = build_daily_sales_summary(fact_orders)

    write_outputs(
        {
            "dim_customers": dim_customers,
            "dim_products": dim_products,
            "fact_orders": fact_orders,
            "agg_customer_revenue": agg_customer_revenue,
            "agg_daily_sales": agg_daily_sales,
        },
        curated_path=curated_path,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run PySpark E-Commerce ETL job.")
    parser.add_argument("--raw-path", required=True, help="S3 URI or local path to raw batch folder.")
    parser.add_argument("--curated-path", required=True, help="S3 URI or local path for curated output.")
    parser.add_argument("--batch-date", required=True, help="Batch date (YYYY-MM-DD).")
    args = parser.parse_args()

    spark = create_spark_session()
    try:
        run_etl(spark, raw_path=args.raw_path, curated_path=args.curated_path, batch_date=args.batch_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
