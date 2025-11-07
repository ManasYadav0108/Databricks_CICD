# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.window import *
from pyspark.sql.types import *

# COMMAND ----------

df_Product= spark.read.format("parquet") \
    .load(f"/Volumes/data_project_cata/default/bronze_ext_location/Product_output")

df_Product = df_Product.drop("_rescued_data")

df_Product.display()

# COMMAND ----------

df_Product.createOrReplaceTempView("product")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Function
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DROP FUNCTION IF EXISTS data_project_cata.bronze.discount_func;
# MAGIC
# MAGIC Create or replace function data_project_cata.bronze.discount_func(p_price Double)
# MAGIC returns double
# MAGIC language sql
# MAGIC return p_price * 0.90

# COMMAND ----------

# MAGIC %sql
# MAGIC select product_id, price, data_project_cata.bronze.discount_func(price) as discounted_price
# MAGIC from product

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace function data_project_cata.bronze.upper_func(p_brand String)
# MAGIC returns string
# MAGIC LANGUAGE PYTHON
# MAGIC AS
# MAGIC $$
# MAGIC     return p_brand.upper()
# MAGIC $$
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select product_id, brand, data_project_cata.bronze.upper_func(brand) as brand_upper
# MAGIC from product

# COMMAND ----------


df_Product = df_Product.withColumn(
    "upper_brand",
    expr("data_project_cata.bronze.upper_func(brand)")
)

df_Product = df_Product.withColumn(
    "discounted_price",
    expr("data_project_cata.bronze.discount_func(price)")
)

df_Product.display()

# COMMAND ----------

df_Product = df_Product.withColumn(
    "discounted_price",
    round(expr("data_project_cata.bronze.discount_func(price)"), 2)
)

df_Product.display()

# COMMAND ----------

df_Product.write.format("delta").mode("append").save("/Volumes/data_project_cata/default/silver_ext_location/Product")

# COMMAND ----------

df_Product.display()


# COMMAND ----------

# read_df = spark.read.format("delta").load(
#     "/Volumes/data_project_cata/default/silver_ext_location/Customer"
# )
# read_df.display()
df_Product.write.format("delta").mode("overwrite").saveAsTable('data_project_cata.silver.products_silver')
