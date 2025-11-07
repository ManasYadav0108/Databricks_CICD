# Databricks notebook source
df_Region = spark.read.table("data_project_cata.bronze.regions")
df_Region.display()

# COMMAND ----------

df_Region.write.format("delta").mode("overwrite").save("/Volumes/data_project_cata/default/silver_ext_location/Region")

# COMMAND ----------

df = spark.read.format("delta").load("/Volumes/data_project_cata/default/silver_ext_location/Product")
df.display()

# COMMAND ----------

df_Region.write.format("delta").mode("overwrite").saveAsTable("data_project_cata.silver.regions_silver")

