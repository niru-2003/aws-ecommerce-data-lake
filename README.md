# AWS E-commerce Data Lake (S3 · Glue PySpark · Athena)

A serverless data pipeline on AWS that takes raw e-commerce CSV files, cleans and validates them with PySpark, stores them as partitioned Parquet, and makes them queryable with SQL.

## Architecture

```mermaid
flowchart LR
    A[Raw CSVs<br/>S3 raw/] --> B[AWS Glue<br/>PySpark job]
    B --> C[Curated Parquet<br/>S3 curated/<br/>partitioned by year, month]
    B --> R[Rejected rows<br/>S3 rejected/]
    C --> D[Glue Crawler]
    D --> E[Glue Data Catalog]
    E --> F[Amazon Athena<br/>SQL analysis]
```

## Tech stack

- **Storage:** Amazon S3 (raw / curated / rejected / query-results layers)
- **Processing:** AWS Glue (PySpark, Glue 5.0)
- **Catalog:** AWS Glue Crawler + Data Catalog
- **Querying:** Amazon Athena (SQL: CTEs, window functions)
- **Security:** IAM role scoped to the project bucket (least privilege)
- **Monitoring:** Amazon CloudWatch logs

## Dataset

[Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle. The data files are **not** included in this repo; download them from Kaggle and upload to your own S3 bucket.

Tables used: orders, order items, payments, customers, products, category translation.

## What the Glue job does (`glue_job.py`)

1. Reads six raw CSV tables from S3.
2. Removes duplicates and casts prices and timestamps to proper types.
3. Aggregates payments to one row per order before joining, so item rows are not duplicated and revenue is not inflated.
4. Joins orders, items, customers, products and payments into one order-item table.
5. Runs data quality checks and sends failing rows to `rejected/`:
   - missing or negative price
   - item with no matching order
   - order with no matching customer
6. Derives `delivery_delay_days` (delivered date minus estimated date).
7. Writes Parquet to `curated/`, partitioned by `purchase_year` and `purchase_month`.

### Data quality result

```
DQ REPORT: total=112650 clean=112650 rejected=0
```

![Data quality report](screenshots/dq-report.png)

## Analysis in Athena (`queries.sql`)

| # | Question | SQL techniques |
|---|----------|----------------|
| 1 | Monthly revenue and month-over-month growth | CTE, `LAG()` |
| 2 | Top 5 product categories by revenue each year | CTE, `RANK() OVER (PARTITION BY ...)` |
| 3 | Delivery delay and % late orders by customer state | CTE, aggregation, `HAVING` |
| 4 | Repeat vs one-time customers | CTE, `SUM() OVER ()` |

### Results

![Monthly revenue](screenshots/athena-monthly-revenue.png)
![Top categories](screenshots/athena-top-categories.png)
![Delivery delay by state](screenshots/athena-delivery-delay.png)
![Repeat vs one-time customers](screenshots/athena-repeat-customers.png)

**Key findings:** *(write 2-3 sentences from your own results here, for example which categories lead revenue, which states have the longest delays, and the share of repeat customers.)*

## How to reproduce

1. Create an S3 bucket with folders `raw/`, `curated/`, `rejected/`, `athena-results/`. Upload each CSV into its own subfolder under `raw/` (`orders`, `order_items`, `payments`, `customers`, `products`, `category_translation`).
2. Create an IAM role for Glue with `AWSGlueServiceRole` plus a policy limited to your bucket.
3. Create a Glue Spark job, paste `glue_job.py`, and add the job parameter `--BUCKET = <your-bucket-name>`.
4. Run the job and check `curated/` for partitioned Parquet files.
5. Create a Glue Crawler on `curated/order_items_enriched/` with target database `olist_db`, and run it.
6. In Athena, set the query result location to `s3://<your-bucket>/athena-results/` and run the queries in `queries.sql`.

## Challenges and what I learned

- Set up IAM roles and permissions for Glue, including access to the Glue assets bucket.
- Debugged job failures using CloudWatch logs.
- Learned why joining a one-to-many table (payments) before aggregating inflates revenue.
- *(add one or two of your own learnings here)*

## Possible improvements

- Trigger the job automatically with an S3 event and Lambda.
- Define the infrastructure as code (CloudFormation or Terraform).
- Add a dashboard on top of Athena.

## Cost and cleanup

The project uses a small dataset and serverless services. After finishing, delete the Glue job, crawler and database and empty the S3 bucket to avoid charges.

---

Built by **Niranjhani V** · [LinkedIn](https://linkedin.com/in/niranjhani-v) · [GitHub](https://github.com/niru-2003)
