# Databricks notebook source
dbutils.widgets.text("storage_account", "", "ADLS storage account name")
account = dbutils.widgets.get("storage_account").strip()
if not account:
    raise ValueError("Set storage_account to the ADLS account name and rerun.")
root = f"abfss://retail@{account}.dfs.core.windows.net"

# COMMAND ----------

dbutils.fs.ls(
    f"{root}/bronze/"
)

# COMMAND ----------

bronze_path = f"{root}/bronze/"

df_products = spark.read.parquet(bronze_path + "dbo.products.parquet")
df_stores = spark.read.parquet(bronze_path + "dbo.stores.parquet")
df_transactions = spark.read.parquet(bronze_path + "dbo.transactions.parquet")

# COMMAND ----------

dbutils.fs.ls(bronze_path + "teena-akumenbyq/")

# COMMAND ----------

print("Products:", df_products.count())
print("Stores:", df_stores.count())
print("Transactions:", df_transactions.count())

# COMMAND ----------

df_customers = (
    spark.read
    .option("multiline", "true")
    .option("recursiveFileLookup", "true")
    .json(bronze_path + "teena-akumenbyq/")
)

display(df_customers)

# COMMAND ----------

df_customers.printSchema()

# COMMAND ----------

from pyspark.sql.functions import (
    col, trim, initcap, lower, concat_ws,
    to_date, current_timestamp
)

# COMMAND ----------

df_transactions = (
    df_transactions
    .select(
        col("transaction_id").cast("int"),
        col("customer_id").cast("int"),
        col("product_id").cast("int"),
        col("store_id").cast("int"),
        col("quantity").cast("int"),
        to_date(col("transaction_date")).alias("transaction_date")
    )
    .dropna(subset=[
        "transaction_id", "customer_id",
        "product_id", "store_id"
    ])
    .filter(col("quantity") > 0)
    .dropDuplicates(["transaction_id"])
)

display(df_transactions)

# COMMAND ----------

df_products = (
    df_products
    .select(
        col("product_id").cast("int"),
        trim(col("product_name")).alias("product_name"),
        initcap(trim(col("category"))).alias("category"),
        col("price").cast("double")
    )
    .dropDuplicates(["product_id"])
)

display(df_products)

# COMMAND ----------

df_stores = (
    df_stores
    .select(
        col("store_id").cast("int"),
        trim(col("store_name")).alias("store_name"),
        initcap(trim(col("location"))).alias("location")
    )
    .dropDuplicates(["store_id"])
)

display(df_stores)

# COMMAND ----------

df_customers = (
    df_customers
    .select(
        col("customer_id").cast("int"),
        trim(col("first_name")).alias("first_name"),
        trim(col("last_name")).alias("last_name"),
        lower(trim(col("email"))).alias("email"),
        initcap(trim(col("city"))).alias("city"),
        to_date(col("registration_date")).alias("registration_date")
    )
    .withColumn(
        "customer_name",
        concat_ws(" ", "first_name", "last_name")
    )
    .dropna(subset=["customer_id"])
    .dropDuplicates(["customer_id"])
)

display(df_customers)

# COMMAND ----------

orphans = df_transactions.join(
    df_customers,
    "customer_id",
    "left_anti"
)

print("Transactions with no matching customer:", orphans.count())

display(orphans)

# COMMAND ----------

df_silver = (
    df_transactions
    .join(df_products, "product_id", "inner")
    .join(df_stores, "store_id", "inner")
    .join(df_customers, "customer_id", "left")
    .withColumn("total_amount", col("quantity") * col("price"))
    .withColumn("silver_load_ts", current_timestamp())
    .select(
        "transaction_id", "transaction_date",
        "customer_id", "customer_name", "email", "city",
        "product_id", "product_name", "category", "price",
        "store_id", "store_name", "location",
        "quantity", "total_amount", "silver_load_ts"
    )
)

# COMMAND ----------

display(df_silver)

print(df_silver.count())

# COMMAND ----------

silver_path = f"{root}/silver"

# COMMAND ----------

(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{silver_path}/retail_transactions")
)

# COMMAND ----------

spark.sql("CREATE DATABASE IF NOT EXISTS retail")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS retail.silver_retail_transactions
    USING DELTA
    LOCATION '{silver_path}/retail_transactions'
""")
