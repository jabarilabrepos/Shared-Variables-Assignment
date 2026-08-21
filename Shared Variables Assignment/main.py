import os
import random
import sys
import time
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import *

os.environ["PYSPARK_PYTHON"] = sys.executable

spark = (
    SparkSession.builder
    .appName("SharedVariablesAssignment")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)

def generate_transaction_data(num_records=10000):
    categories = ["Electronics", "Clothing", "Books", "Home", "Sports", "Beauty"]
    regions = ["North", "South", "East", "West", "Central"]

    data = []
    base_date = datetime(2024, 1, 1)

    for i in range(num_records):
        transaction_id = f"TXN_{i:06d}"
        customer_id = f"CUST_{random.randint(1, 2000):05d}"
        product_category = random.choice(categories)
        region = random.choice(regions)
        amount = round(random.uniform(10.0, 500.0), 2)
        quantity = random.randint(1, 5)
        transaction_date = base_date + timedelta(days=random.randint(0, 365))

        data.append(
            (
                transaction_id,
                customer_id,
                product_category,
                region,
                amount,
                quantity,
                transaction_date.date(),
            )
        )

    return data


# Create the sample transaction DataFrame.
schema = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("region", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("transaction_date", DateType(), True),
    ]
)

transactions = generate_transaction_data() 
df = spark.createDataFrame(transactions, schema)

df.cache()

print("Sample Transaction Data")
df.show(10)
print(f"Total transactions: {df.count()}")

# Create broadcast variables for small reference data.
category_discounts = {
    "Electronics": 0.10,
    "Clothing": 0.15,
    "Books": 0.05,
    "Home": 0.08,
    "Sports": 0.12,
    "Beauty": 0.20,
}

region_tax_rates = {
    "North": 0.08,
    "South": 0.06,
    "East": 0.09,
    "West": 0.07,
    "Central": 0.05,
}

broadcast_discounts = spark.sparkContext.broadcast(category_discounts)
broadcast_tax_rates = spark.sparkContext.broadcast(region_tax_rates)


def calculate_final_price(row):
    discount_rate = broadcast_discounts.value[row.product_category]
    tax_rate = broadcast_tax_rates.value[row.region]
    final_price = row.amount * (1 - discount_rate) * (1 + tax_rate)

    return (
        row.transaction_id,
        row.product_category,
        row.region,
        row.amount,
        discount_rate,
        tax_rate,
        float(f"{final_price:.2f}"),
    )


# Time the broadcast-variable map approach.
broadcast_start = time.perf_counter()
broadcast_result_rdd = df.rdd.map(calculate_final_price)
broadcast_count = broadcast_result_rdd.count()
broadcast_time = time.perf_counter() - broadcast_start
broadcast_sample = broadcast_result_rdd.take(5)

print("Broadcast Result Sample")
for row in broadcast_sample:
    print(row)

# Create small reference DataFrames for the join approach.
discount_data = list(category_discounts.items())
tax_data = list(region_tax_rates.items())

discount_df = spark.createDataFrame(discount_data, ["category", "discount_rate"])
tax_df = spark.createDataFrame(tax_data, ["region", "tax_rate"])

# Join transactions to the reference DataFrames and calculate final price.
joined_df = (
    df.join(discount_df, df.product_category == discount_df.category, "left")
    .join(tax_df, "region", "left")
    .withColumn(
        "final_price",
        col("amount") * (1 - col("discount_rate")) * (1 + col("tax_rate")),
    )
)

join_sample_df = joined_df.select(
    "transaction_id",
    "product_category",
    "region",
    "amount",
    "discount_rate",
    "tax_rate",
    "final_price",
)

# Time the DataFrame join approach.
join_start = time.perf_counter()
join_count = join_sample_df.count()
join_time = time.perf_counter() - join_start

print("Joined Result Sample")
join_sample_df.show(5)

print(f"Broadcast approach count: {broadcast_count}")
print(f"Join approach count: {join_count}")
print(f"Broadcast approach time: {broadcast_time:.4f} seconds")
print(f"Join approach time: {join_time:.4f} seconds")
print("Performance may vary depending on dataset size, Spark configuration, and environment.")

# Create accumulators for simple transaction metrics.
total_transactions_acc = spark.sparkContext.accumulator(0)
high_value_acc = spark.sparkContext.accumulator(0)
electronics_acc = spark.sparkContext.accumulator(0)
large_quantity_acc = spark.sparkContext.accumulator(0)


def process_transaction(row):
    total_transactions_acc.add(1)

    if row.amount > 400:
        high_value_acc.add(1)

    if row.product_category == "Electronics":
        electronics_acc.add(1)

    if row.quantity >= 4:
        large_quantity_acc.add(1)


# Update accumulator values while processing each row.
df.foreach(process_transaction)

print("Accumulator Results")
print(f"Total processed transactions: {total_transactions_acc.value}")
print(f"High-value transactions: {high_value_acc.value}")
print(f"Electronics transactions: {electronics_acc.value}")
print(f"Large-quantity transactions: {large_quantity_acc.value}")

spark.stop()





