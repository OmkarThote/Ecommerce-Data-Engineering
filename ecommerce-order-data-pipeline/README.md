# End-to-End E-Commerce Data Engineering Pipeline

**Resume Title:** *End-to-End E-Commerce Data Engineering Pipeline*  
**Tech Stack:** AWS S3, AWS Lambda, PySpark, SQL, Snowflake, Python

---

## Project Objective

Build an automated, event-driven, end-to-end data engineering pipeline that ingests raw e-commerce order, customer, and product datasets into Amazon S3, triggers an AWS Lambda orchestrator upon file arrival, transforms and enriches the datasets in PySpark, loads curated dimensional and fact tables into Snowflake, and generates analytical business reports using SQL.

---

## Architecture

```text
+-------------------+       +-------------------+       +---------------------------+
| Raw Datasets      | ----> | Amazon S3 (Raw)   | ----> | AWS Lambda                |
| orders.csv        |       | batch_date=YYYY.. |       | (S3 ObjectCreated Event)  |
| customers.csv     |       +-------------------+       | Validates batch readiness |
| products.csv      |                                   +-------------+-------------+
+-------------------+                                                 |
                                                                      v
+-------------------+       +-------------------+       +---------------------------+
| SQL Business      | <---- | Snowflake DW      | <---- | PySpark ETL Job           |
| Reports           |       | DIM_CUSTOMERS     |       | - Schema validation       |
| - Executive KPIs  |       | DIM_PRODUCTS      |       | - Deduplication           |
| - Top Customers   |       | FACT_ORDERS       |       | - Customer/Product joins  |
| - Category Sales  |       | AGG_CUSTOMER_REV  |       | - Revenue & order counts  |
| - Monthly Trends  |       | AGG_DAILY_SALES   |       | - Parquet & CSV outputs   |
+-------------------+       +-------------------+       +---------------------------+
```

---

## Implementation Breakdown (8 Steps)

1. **Collect order, customer, and product datasets** — `src/ingestion/generate_sample_data.py` generates realistic `orders.csv`, `customers.csv`, and `products.csv` datasets (including intentional duplicate records, mixed casing, whitespace, and cancelled/returned orders to validate ETL quality controls).
2. **Upload raw data to S3** — `src/ingestion/s3_uploader.py` uploads raw CSVs into date-partitioned S3 keys (`raw/batch_date=YYYY-MM-DD/<dataset>/<dataset>.csv`) using `boto3` (with `--local` staging support).
3. **Trigger Lambda when new files arrive** — `src/lambda_fn/s3_trigger_handler.py` & `infra/template.yaml` handle `s3:ObjectCreated:*` events, confirm all 3 required datasets exist for the batch date, and launch the PySpark ETL job (AWS Glue, EMR Serverless, or local mode).
4. **Process datasets using PySpark** — `src/spark_jobs/ecommerce_etl.py` enforces explicit `StructType` schemas, trims/normalizes fields, filters invalid quantities/prices, and deduplicates records.
5. **Perform customer and order joins** — `enrich_orders()` joins `orders` with `customers` (`customer_id`) and `products` (`product_id`) into an enriched `FACT_ORDERS` table.
6. **Calculate total revenue and order counts** — Computes line-level `gross_amount`, `discount_amount`, `net_revenue`, and `profit_amount`, plus aggregated `AGG_CUSTOMER_REVENUE` and `AGG_DAILY_SALES` tables (`total_revenue`, `total_order_count`, `fulfilled_order_count`, `avg_order_value`).
7. **Load transformed data into Snowflake** — `sql/snowflake_ddl.sql` & `src/snowflake_loader/load_to_snowflake.py` stage curated files (`PUT` -> `@ECOMMERCE_CURATED_STAGE`) and load them via `COPY INTO` into Snowflake star-schema and aggregate tables.
8. **Generate business reports using SQL** — `sql/business_reports.sql` produces 6 analytical reports:
   - Executive KPI Summary
   - Top 10 Customers by Total Revenue
   - Revenue & Order Count by Product Category
   - Monthly Revenue & Order Count Trend
   - Country & Customer Segment Performance
   - Order Status & Payment Method Breakdown

---

## Project Structure

```text
ecommerce-order-data-pipeline/
├── config/
│   └── pipeline_config.py            # Environment-driven configuration
├── data/
│   └── raw/                          # Raw CSV datasets (orders, customers, products)
├── infra/
│   └── template.yaml                 # AWS SAM template (S3 buckets, Lambda, IAM)
├── scripts/
│   └── run_local_pipeline.py         # One-command local end-to-end pipeline runner
├── sql/
│   ├── snowflake_ddl.sql             # Snowflake warehouse, stage, dims, facts, aggs
│   └── business_reports.sql          # Analytical SQL business reports
├── src/
│   ├── ingestion/
│   │   ├── generate_sample_data.py   # Synthetic dataset generator
│   │   └── s3_uploader.py            # boto3 S3 uploader (+ local staging mode)
│   ├── lambda_fn/
│   │   └── s3_trigger_handler.py     # S3 event-triggered Lambda orchestrator
│   ├── spark_jobs/
│   │   └── ecommerce_etl.py          # PySpark ETL & aggregations job
│   ├── snowflake_loader/
│   │   └── load_to_snowflake.py      # Snowflake PUT + COPY INTO loader
│   └── local_runner/
│       └── simulator.py              # Local mirror (pandas + SQLite) for offline execution
└── tests/
    └── test_pipeline.py              # Unit & end-to-end integration tests
```

---

## Quick Start

### 1. Run Locally (Zero Cloud Credentials Required)

```bash
pip install -r requirements.txt
python scripts/run_local_pipeline.py
```

This runs all 8 steps locally: generates raw CSVs, stages them into `local_datalake/`, invokes the Lambda S3 event handler, executes the cleaning/joining/revenue transformations, loads the Snowflake-mirrored tables into `output/ecommerce_dw.sqlite`, and writes all 6 SQL business reports to `output/reports/`.

### 2. Run Tests

```bash
python -m unittest discover -s tests -v
```

### 3. Deploy & Run on AWS + Snowflake

1. Copy `.env.example` to `.env` and fill in your AWS & Snowflake credentials.
2. Deploy S3 buckets and Lambda trigger using AWS SAM:
   ```bash
   sam build -t infra/template.yaml
   sam deploy --guided
   ```
3. Initialize Snowflake objects by running `sql/snowflake_ddl.sql` in Snowflake.
4. Run the PySpark ETL job (via AWS Glue / EMR Serverless triggered by Lambda, or locally with Spark):
   ```bash
   spark-submit src/spark_jobs/ecommerce_etl.py \
     --raw-path s3://ecommerce-raw-data-bucket/raw/batch_date=2026-11-26 \
     --curated-path s3://ecommerce-curated-data-bucket/curated/batch_date=2026-11-26 \
     --batch-date 2026-11-26
   ```
5. Load curated CSVs into Snowflake and run `sql/business_reports.sql`:
   ```bash
   python -m src.snowflake_loader.load_to_snowflake --curated-csv-root local_datalake/curated/batch_date=2026-11-26/csv
   ```

---

## Resume Bullet Points (Ready to Use)

- **End-to-End E-Commerce Data Engineering Pipeline** *(AWS S3, Lambda, PySpark, SQL, Snowflake)*
  - Architected an event-driven ETL pipeline ingesting order, customer, and product datasets into partitioned **Amazon S3** buckets, triggering **AWS Lambda** upon file arrival to orchestrate batch processing.
  - Built **PySpark** transformations with explicit schema enforcement, deduplication, multi-table joins, and customer/daily revenue aggregations (`net_revenue`, `profit_amount`, `total_order_count`, `avg_order_value`).
  - Designed a **Snowflake** star schema (`DIM_CUSTOMERS`, `DIM_PRODUCTS`, `FACT_ORDERS`, `AGG_CUSTOMER_REVENUE`, `AGG_DAILY_SALES`) loaded via internal stages (`PUT` + `COPY INTO`) and authored **SQL** business reports for executive KPIs, cohort/segment revenue, and category performance.
