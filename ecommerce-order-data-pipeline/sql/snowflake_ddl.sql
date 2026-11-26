-- =============================================================================
-- Snowflake DDL: End-to-End E-Commerce Data Engineering Pipeline
-- =============================================================================

CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
    WITH WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;

CREATE DATABASE IF NOT EXISTS ECOMMERCE_DW;
CREATE SCHEMA IF NOT EXISTS ECOMMERCE_DW.ANALYTICS;

USE WAREHOUSE COMPUTE_WH;
USE DATABASE ECOMMERCE_DW;
USE SCHEMA ANALYTICS;

-- File format & stage for PySpark curated CSV or Parquet outputs
CREATE OR REPLACE FILE FORMAT ECOMMERCE_CSV_FORMAT
    TYPE = 'CSV'
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER = 1
    NULL_IF = ('', 'NULL', 'null');

CREATE OR REPLACE STAGE ECOMMERCE_CURATED_STAGE
    FILE_FORMAT = ECOMMERCE_CSV_FORMAT;

-- 1. Customer Dimension
CREATE OR REPLACE TABLE DIM_CUSTOMERS (
    customer_id     VARCHAR(32)     PRIMARY KEY,
    customer_name   VARCHAR(128)    NOT NULL,
    email           VARCHAR(256),
    country         VARCHAR(64),
    city            VARCHAR(64),
    segment         VARCHAR(64),
    signup_date     DATE
);

-- 2. Product Dimension
CREATE OR REPLACE TABLE DIM_PRODUCTS (
    product_id      VARCHAR(32)     PRIMARY KEY,
    product_name    VARCHAR(256)    NOT NULL,
    category        VARCHAR(64),
    sub_category    VARCHAR(64),
    unit_price      NUMBER(12, 2),
    unit_cost       NUMBER(12, 2)
);

-- 3. Enriched Order Fact Table
CREATE OR REPLACE TABLE FACT_ORDERS (
    order_id            VARCHAR(32)     PRIMARY KEY,
    customer_id         VARCHAR(32)     NOT NULL,
    customer_name       VARCHAR(128),
    country             VARCHAR(64),
    city                VARCHAR(64),
    customer_segment    VARCHAR(64),
    product_id          VARCHAR(32)     NOT NULL,
    product_name        VARCHAR(256),
    category            VARCHAR(64),
    sub_category        VARCHAR(64),
    order_timestamp     TIMESTAMP_NTZ,
    order_date          DATE,
    quantity            INTEGER,
    unit_price          NUMBER(12, 2),
    discount_pct        NUMBER(5, 2),
    gross_amount        NUMBER(12, 2),
    discount_amount     NUMBER(12, 2),
    net_revenue         NUMBER(12, 2),
    total_cost          NUMBER(12, 2),
    profit_amount       NUMBER(12, 2),
    order_status        VARCHAR(32),
    payment_method      VARCHAR(64),
    batch_date          DATE
);

-- 4. Pre-Aggregated Customer Revenue Summary
CREATE OR REPLACE TABLE AGG_CUSTOMER_REVENUE (
    customer_id             VARCHAR(32) PRIMARY KEY,
    customer_name           VARCHAR(128),
    country                 VARCHAR(64),
    customer_segment        VARCHAR(64),
    total_order_count       INTEGER,
    fulfilled_order_count   INTEGER,
    total_units_purchased   INTEGER,
    total_revenue           NUMBER(14, 2),
    total_profit            NUMBER(14, 2),
    avg_order_value         NUMBER(12, 2),
    last_order_date         DATE
);

-- 5. Pre-Aggregated Daily Sales Summary by Category
CREATE OR REPLACE TABLE AGG_DAILY_SALES (
    order_date              DATE,
    category                VARCHAR(64),
    order_count             INTEGER,
    fulfilled_order_count   INTEGER,
    units_sold              INTEGER,
    gross_revenue           NUMBER(14, 2),
    total_revenue           NUMBER(14, 2),
    total_profit            NUMBER(14, 2),
    PRIMARY KEY (order_date, category)
);
