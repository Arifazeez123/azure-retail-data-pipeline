# Databricks notebook source
dbutils.widgets.text("storage_account", "", "ADLS storage account name")
account = dbutils.widgets.get("storage_account").strip()
if not account:
    raise ValueError("Set storage_account to the ADLS account name and rerun.")
root = f"abfss://retail@{account}.dfs.core.windows.net"

# COMMAND ----------

silver_path = f"{root}/silver"

gold_path = f"{root}/gold"

# COMMAND ----------

from pyspark.sql.functions import (
    sum as _sum,
    count,
    avg,
    round as _round,
    countDistinct
)

# COMMAND ----------

df_silver = (
    spark.read
    .format("delta")
    .load(f"{silver_path}/retail_transactions")
)

# COMMAND ----------

display(df_silver)
print(df_silver.count())

# COMMAND ----------

df_gold_sales = (
    df_silver
    .groupBy(
        "transaction_date",
        "product_id",
        "product_name",
        "category",
        "store_id",
        "store_name",
        "location"
    )
    .agg(
        _sum("quantity").alias("total_quantity_sold"),
        _round(_sum("total_amount"), 2).alias("total_sales_amount"),
        count("transaction_id").alias("number_of_transactions"),
        _round(avg("total_amount"), 2).alias("average_transaction_value")
    )
)

# COMMAND ----------

display(df_gold_sales)

# COMMAND ----------

(
    df_gold_sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/sales_summary")
)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS retail.gold_sales_summary
    USING DELTA
    LOCATION '{gold_path}/sales_summary'
""")

# COMMAND ----------

df_gold_store = (
    df_silver
    .groupBy("store_id", "store_name", "location")
    .agg(
        _round(_sum("total_amount"), 2).alias("total_sales"),
        _sum("quantity").alias("units_sold"),
        countDistinct("customer_id").alias("unique_customers")
    )
)

df_gold_store.write.format("delta") \
    .mode("overwrite") \
    .save(f"{gold_path}/store_performance")

display(df_gold_store)

# COMMAND ----------

df_gold_category = (
    df_silver
    .groupBy("category")
    .agg(
        _round(_sum("total_amount"), 2).alias("total_sales"),
        _sum("quantity").alias("units_sold")
    )
)

df_gold_category.write.format("delta") \
    .mode("overwrite") \
    .save(f"{gold_path}/category_performance")

display(df_gold_category)

# COMMAND ----------

df_gold_customer = (
    df_silver
    .groupBy("customer_id", "customer_name", "city")
    .agg(
        _round(_sum("total_amount"), 2).alias("lifetime_spend"),
        count("transaction_id").alias("orders")
    )
)

df_gold_customer.write.format("delta") \
    .mode("overwrite") \
    .save(f"{gold_path}/customer_spend")

display(df_gold_customer)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS retail.gold_store_performance
    USING DELTA
    LOCATION '{gold_path}/store_performance'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS retail.gold_category_performance
    USING DELTA
    LOCATION '{gold_path}/category_performance'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS retail.gold_customer_spend
    USING DELTA
    LOCATION '{gold_path}/customer_spend'
""")

# COMMAND ----------

display(df_gold_store.orderBy("total_sales", ascending=False))

df_gold_store.select(
    _round(_sum("total_sales"), 2).alias("grand_total")
).show()
