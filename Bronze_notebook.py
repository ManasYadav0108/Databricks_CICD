# Databricks notebook source
# MAGIC %md ### Parameters
# MAGIC

# COMMAND ----------


dbutils.widgets.text("file_name", "")
dbutils.widgets.get("file_name")

# COMMAND ----------

p_file_name = dbutils.widgets.get("file_name")
p_file_name

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Data Reading

# COMMAND ----------

# %fs mkdirs /Volumes/default/bronze

# COMMAND ----------

# DBTITLE 1,Dummy_Code
# df = (spark.readStream
#       .format("cloudFiles")                           # correct format
#       .option("cloudFiles.format", "parquet")
#       .option("cloudFiles.schemaLocation", "/Volumes/data_project_cata/default/silver_ext_location/checkpoint_order")
#       .load("/Volumes/data_project_cata/default/bronze_ext_location/orders/"))



# Batch read from internal folder (Bronze layer)
# df = spark.read.format("parquet")\
#     .load("/Volumes/data_project_cata/default/bronze_ext_location/orders/")

# display(df, checkpointLocation="/Volumes/data_project_cata/default/silver_ext_location/temp_display_chk_orders")

# display(
#     df,
#     checkpointLocation="/Volumes/data_project_cata/default/silver_ext_location/temp_checkpoint_order"
# )

# df.display()


# COMMAND ----------

# DBTITLE 1,Working_Concept
# data reading  

df = (spark.readStream
      .format("cloudFiles")                           # correct format
      .option("cloudFiles.format", "parquet")
      .option("cloudFiles.schemaLocation", f"/Volumes/data_project_cata/default/bronze_ext_location/checkpoint_{p_file_name}")
      .load(f"/Volumes/data_project_cata/default/source_ext_location/{p_file_name}/")) 


# display(
#     df,
#     checkpointLocation="/Volumes/data_project_cata/default/bronze_ext_location/temp_checkpoint_orders"
# )

# df.display()



# COMMAND ----------

# DBTITLE 1,Write_data

(df.writeStream
    .format("parquet")   # or better: "delta"
    .option("checkpointLocation", f"/Volumes/data_project_cata/default/bronze_ext_location/checkpoint_{p_file_name}")
    .option("path", f"/Volumes/data_project_cata/default/bronze_ext_location/{p_file_name}_output")
    .trigger(once=True)
    .start())


# COMMAND ----------

# MAGIC %md
# MAGIC ####Data reading after the `ingestion`

# COMMAND ----------

# Batch read from internal folder (Bronze layer)
# df_bronze = spark.read.format("parquet")\
#     .load(f"/Volumes/data_project_cata/default/bronze_ext_location/{{p_file_name}_output}/")

df_bronze = spark.read.format("parquet") \
    .load(f"/Volumes/data_project_cata/default/bronze_ext_location/{p_file_name}_output/")

df_bronze.display()
