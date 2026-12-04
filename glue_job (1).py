"""
Glue PySpark job: raw Olist CSVs (S3 raw/) -> cleaned, validated, partitioned Parquet (S3 curated/).
Rows that fail data quality checks go to S3 rejected/ and the counts are logged to CloudWatch.

Job parameter required: --BUCKET <your-bucket-name>
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
bucket = args["BUCKET"]

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

RAW = f"s3://{bucket}/raw"
CURATED = f"s3://{bucket}/curated/order_items_enriched"
REJECTED = f"s3://{bucket}/rejected/order_items_enriched"


def read_csv(folder):
    df = spark.read.option("header", True).csv(f"{RAW}/{folder}/")
    # Some Kaggle CSVs carry a hidden BOM character in the first header; strip it.
    return df.toDF(*[c.replace("\ufeff", "").strip() for c in df.columns])


# ---------- 1. Read raw data ----------
orders = read_csv("orders")
items = read_csv("order_items")
payments = read_csv("payments")
customers = read_csv("customers")
products = read_csv("products")
translation = read_csv("category_translation")

# ---------- 2. Clean and type-cast ----------
orders = (
    orders.dropDuplicates(["order_id"])
    .withColumn("purchase_ts", F.to_timestamp("order_purchase_timestamp"))
    .withColumn("delivered_ts", F.to_timestamp("order_delivered_customer_date"))
    .withColumn("estimated_ts", F.to_timestamp("order_estimated_delivery_date"))
    .select("order_id", "customer_id", "order_status", "purchase_ts", "delivered_ts", "estimated_ts")
)

items = (
    items.dropDuplicates(["order_id", "order_item_id"])
    .withColumn("price", F.col("price").cast("double"))
    .withColumn("freight_value", F.col("freight_value").cast("double"))
    .select("order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value")
)

# An order can have several payment rows. Aggregate to one row per order BEFORE joining,
# otherwise item rows get duplicated and revenue is inflated.
payments_per_order = (
    payments.withColumn("payment_value", F.col("payment_value").cast("double"))
    .groupBy("order_id")
    .agg(F.sum("payment_value").alias("order_payment_total"))
)

customers = customers.dropDuplicates(["customer_id"]).select(
    "customer_id", "customer_unique_id", "customer_state"
)

products = (
    products.dropDuplicates(["product_id"])
    .join(translation, "product_category_name", "left")
    .select(
        "product_id",
        F.coalesce(F.col("product_category_name_english"), F.lit("unknown")).alias("product_category"),
    )
)

# ---------- 3. Join ----------
enriched = (
    items.join(orders, "order_id", "left")
    .join(customers, "customer_id", "left")
    .join(products, "product_id", "left")
    .join(payments_per_order, "order_id", "left")
    .cache()
)

# ---------- 4. Data quality checks ----------
bad_row = (
    F.col("price").isNull()
    | (F.col("price") < 0)               # missing or negative price
    | F.col("purchase_ts").isNull()      # item with no matching order
    | F.col("customer_unique_id").isNull()  # order with no matching customer
)

rejected = enriched.filter(bad_row)
clean = enriched.filter(~bad_row)

total_rows = enriched.count()
rejected_rows = rejected.count()
print(f"DQ REPORT: total={total_rows} clean={total_rows - rejected_rows} rejected={rejected_rows}")

rejected.write.mode("overwrite").parquet(REJECTED)

# ---------- 5. Derive columns and write partitioned Parquet ----------
clean = (
    clean.withColumn("delivery_delay_days", F.datediff("delivered_ts", "estimated_ts"))
    .withColumn("purchase_year", F.year("purchase_ts"))
    .withColumn("purchase_month", F.month("purchase_ts"))
)

(
    clean.select(
        "order_id",
        "order_item_id",
        "customer_unique_id",
        "customer_state",
        "order_status",
        "product_id",
        "product_category",
        "price",
        "freight_value",
        "order_payment_total",
        "purchase_ts",
        "delivered_ts",
        "estimated_ts",
        "delivery_delay_days",
        "purchase_year",
        "purchase_month",
    )
    .write.mode("overwrite")
    .partitionBy("purchase_year", "purchase_month")
    .parquet(CURATED)
)

print("Job finished: curated Parquet written.")
job.commit()
