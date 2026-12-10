
import random
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
    TimestampType
)

random.seed(42)

#
spark = SparkSession.builder \
    .appName("EcommerceOrderAnalytics") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


schema = StructType([
    StructField("order_item_id", IntegerType(), False),
    StructField("order_id", IntegerType(), False),
    StructField("customer_id", IntegerType(), False),
    StructField("product_id", IntegerType(), False),
    StructField("category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("payment_status", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_date", TimestampType(), True)
])


categories = [
    "Electronics",
    "Clothing",
    "Books",
    "Furniture",
    "Sports",
    "Groceries"
]

payment_statuses = [
    "paid",
    "pending",
    "failed",
    "refunded"
]

order_statuses = [
    "placed",
    "shipped",
    "delivered",
    "cancelled"
]


rows = []

for item_id in range(1, 5001):

    order_id = random.randint(1001, 3000)
    customer_id = random.randint(101, 1000)
    product_id = random.randint(1, 500)

    category = random.choice(categories)

    quantity = random.randint(1, 5)
    unit_price = round(random.uniform(100, 50000), 2)
    discount = round(random.uniform(0, 0.30), 2)

    total_amount = round(
        quantity * unit_price * (1 - discount), 2
    )

    payment_status = random.choice(payment_statuses)
    order_status = random.choice(order_statuses)

    order_date = datetime.now() - timedelta(
        days=random.randint(0, 365)
    )

    rows.append((
        item_id,
        order_id,
        customer_id,
        product_id,
        category,
        quantity,
        unit_price,
        discount,
        total_amount,
        payment_status,
        order_status,
        order_date
    ))


df = spark.createDataFrame(rows, schema=schema)


print("\n========== DATASET SCHEMA ==========")
df.printSchema()


print("\n========== FIRST 10 RECORDS ==========")
df.show(10, truncate=False)


print("\n========== TOTAL RECORD COUNT ==========")
total_records = df.count()

print("Total order items:", total_records)


input("\nOpen Spark UI at http://localhost:4040 and press Enter to stop...")

spark.stop()
