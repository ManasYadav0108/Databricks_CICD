# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.window import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md 
# MAGIC ###Data Reading

# COMMAND ----------

df_Customer= spark.read.format("parquet") \
    .load(f"/Volumes/data_project_cata/default/bronze_ext_location/Customer_output")

df_Customer.display()

# COMMAND ----------

df_Customer = df_Customer.drop("_rescued_data")
df_Customer.display()
# df_Customer.write.mode("overwrite").saveAsTable("bronze_customer")

# COMMAND ----------

# @” se pehle ka part rakhna hai (username part):
    
# df_Customer = df_Customer.withColumn(("user_name"), split(col('email'), '@').getItem(0))

# df_Customer.display()



# COMMAND ----------

# Agar aapko “@” ke baad ka part rakhna hai (domain part):

# df_Customer = df_Customer.withColumn("email_domain", split(col("email"), "@").getItem(1))
# df_Customer = df_Customer.withColumn(("email"), split(col('email'), '@'),[1])

df_Customer = df_Customer.withColumn("username", split(col('email'), '@')[0])
df_Customer.withColumn("email", split(col('email'), '@')).display()
df_Customer = df_Customer.withColumn("domains", split(col('email'), '@')[1],)
df_Customer.display()

# COMMAND ----------

df_Customer.groupBy("domains").agg(count("Customer_id").alias("total_customers")).orderBy(desc("total_customers")).display()

# df_Customer.groupBy("domains") \
#     # .agg(count("Customer_id").alias("total_customers")) \
#     # .orderBy(desc("total_customers")) \
#     # .display()


# COMMAND ----------

# Filter by each domain
df_gmail = df_Customer.filter(col("domains") == "gmail.com")
df_hotmail = df_Customer.filter(col("domains") == "hotmail.com")
df_yahoo = df_Customer.filter(col("domains") == "yahoo.com")

# Display results
df_gmail.display()
df_hotmail.display()
df_yahoo.display()

# COMMAND ----------

df_Customer = df_Customer.withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name")))
df_Customer = df_Customer.drop("first_name", "last_name")
df_Customer.display()


# COMMAND ----------

df_Customer.write.format("delta").mode("append").save("/Volumes/data_project_cata/default/silver_ext_location/Customer/")


# COMMAND ----------

# %sql

# CREATE TABLE IF NOT EXISTS data_project_cata.silver.customers_silver
# USING DELTA
# LOCATION '/Volumes/data_project_cata/default/silver_ext_location/Customer/'

read_df = spark.read.format("delta").load(
    "/Volumes/data_project_cata/default/silver_ext_location/Customer"
)
# read_df.display()
read_df.write.format("delta").mode("overwrite").saveAsTable('data_project_cata.silver.customers_silver')




# COMMAND ----------

# MAGIC %sql
# MAGIC select * from data_project_cata.silver.customers_silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN data_project_cata.default;
