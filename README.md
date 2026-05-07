# Distributed Data Pipeline with PySpark + AWS S3

##  Overview

This project implements a **distributed ETL pipeline** using PySpark and Amazon S3.

##  Architecture

Data Generation → S3 (raw) → PySpark (ETL) → S3 (processed, Parquet)

##  Tech Stack

- PySpark (Distributed Processing)
- Amazon S3 (Data Lake)
- Hadoop AWS Connector
- Python

##  Features

- Generates millions of records using Spark
- Writes raw data to S3 (data lake)
- Reads and processes data in distributed mode
- Applies transformations:
  - Data cleaning
  - Deduplication using Window functions
  - Aggregations
- Writes optimized data:
  - Parquet format
  - Partitioned by year and month

##  Pipeline Steps

1. Generate large dataset (millions of rows)
2. Store raw data in S3
3. Read data from S3
4. Transform data:
   - Remove nulls
   - Deduplicate records
   - Aggregate metrics
5. Write processed data:
   - Partitioned Parquet files

##  How to Run

```bash
export AWS_ACCESS_KEY_ID=YOUR_KEY
export AWS_SECRET_ACCESS_KEY=YOUR_SECRET

./scripts/run_spark.sh