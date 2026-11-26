# E-Commerce Order Data Pipeline

## Project Overview
This project demonstrates an end-to-end data engineering pipeline for processing e-commerce orders using AWS, PySpark, SQL, and Snowflake.

## Technologies Used
- Python
- AWS S3
- AWS Lambda
- PySpark
- SQL
- Snowflake
- ETL

## Project Architecture
1. Extract raw customer, product, and order data from CSV files.
2. Upload raw datasets to AWS S3.
3. Trigger AWS Lambda when new files are uploaded.
4. Perform data cleaning and validation.
5. Transform datasets using PySpark.
6. Load transformed data into Snowflake.
7. Perform analytical queries using SQL.

## Project Structure
- datasets/ – Raw CSV datasets
- aws/ – AWS Lambda code
- pyspark/ – Data transformation scripts
- snowflake/ – SQL scripts
- documentation/ – Architecture diagrams

## Key Features
- Automated data ingestion
- Data cleaning and validation
- Duplicate record handling
- Data transformation
- Cloud data storage
- Snowflake data loading
- SQL-based analysis

## Project Status
In Progress

## Author
Omkar

