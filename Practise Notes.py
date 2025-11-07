# Databricks notebook source
from pyspark.sql.functions import lit, rand
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

# COMMAND ----------

# Add salt
salted_df = df.withColumn("salt", (rand() * 10).cast("int"))

# Perform join on salted key
# Suppose df2 is small table with region info
df2 = spark.createDataFrame([("North", "Zone1"), ("South", "Zone2"), ("East", "Zone3")], ["region", "zone"])

# Add salt to both sides for join
salted_df2 = df2.crossJoin(spark.range(10).withColumnRenamed("id", "salt"))

# Join on both region and salt
joined = salted_df.join(salted_df2, ["region", "salt"])
joined.show()


# COMMAND ----------

spark = SparkSession.builder.appName("StarVsSnowflake").getOrCreate()

# Fact and Dimensions (Star Schema)
fact_sales = spark.createDataFrame([
    (1, 101, 201, 1200),
    (2, 102, 202, 950)
], ["Sales_Key", "Product_Key", "Customer_Key", "Sales_Amount"])

dim_product = spark.createDataFrame([
    (101, "iPhone 15", "Mobile"),
    (102, "Galaxy S23", "Mobile")
], ["Product_Key", "Product_Name", "Category"])

dim_customer = spark.createDataFrame([
    (201, "Manas", "North"),
    (202, "Priyesh", "West")
], ["Customer_Key", "Customer_Name", "Region"])

# Star Schema Join
result_star = fact_sales.join(dim_product, "Product_Key") \
                        .join(dim_customer, "Customer_Key") \
                        .groupBy("Region") \
                        .agg(sum("Sales_Amount").alias("Total_Sales"))
result_star.show()


# COMMAND ----------

dim_region = spark.createDataFrame([
    ("North", "N-01"),
    ("West", "W-01")
], ["Region_Name", "Region_Code"])

# Snowflake Join (extra level)
result_snowflake = fact_sales.join(dim_product, "Product_Key") \
                             .join(dim_customer, "Customer_Key") \
                             .join(dim_region, dim_customer.Region == dim_region.Region_Name) \
                             .groupBy("Region_Code") \
                             .agg(sum("Sales_Amount").alias("Total_Sales"))

result_snowflake.show()


# COMMAND ----------

# Create sample DataFrame
data = [
    (i, "Category-" + str(i % 3))
    for i in range(20)
]
df = spark.createDataFrame(
    data,
    ["id", "category"]
)

# Repartition to 4 partitions
df_repart = df.repartition(4)

# Use explain to see partitioning in the physical plan
print("Physical plan for initial DataFrame:")
df.explain()

print("Physical plan after repartition:")
# df_repart.explain()

# COMMAND ----------


