# Databricks notebook source


# COMMAND ----------

# MAGIC %md
# MAGIC ####Data Reading

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

df_Order= spark.read.format("parquet") \
    .load(f"/Volumes/data_project_cata/default/bronze_ext_location/Order_output")

df_Order.display()

# COMMAND ----------

df_Order.printSchema()

# COMMAND ----------

df_Order=df_Order.withColumnRenamed("_rescued_data","rescued_data")

df_Order = df_Order.drop("rescued_data")

# COMMAND ----------

from pyspark.sql.functions import col, year

# df_Order.withColumn("order_date", timestamp(df_Order.order_date)).display()


# df_Order = df_Order .withColumn("order_date", to_timestamp(df_Order.order_date, "MM-dd-yyyy"))
# df_Order.display()
# df_Order.printSchema()

df_Order  = df_Order.withColumn("year", year(col("order_date")))
# df_Order.display()
# df_Order.write.mode("overwrite").saveAsTable("default.Order")))


# COMMAND ----------

df_Order1 = df_Order.withColumn("flag", dense_rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
# df_Order1.display()
# df_Order1.write.mode("overwrite").saveAsTable("default.Order"))

# COMMAND ----------

df_Order1 = df_Order1.withColumn("row_flag", row_number().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
df_Order1 = df_Order1.withColumn("rank_flag", rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))

# COMMAND ----------

df_Order1.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Classes OOPS

# COMMAND ----------

class window:

  def dense_rank(self,df):
    df_dense_rank = df.withColumn("dense_rank",dense_rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))                                                                                                                 
    return df_dense_rank

  def rank(self,df):
    df_rank = df.withColumn("rank",rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
    return df_rank
  def row_number(self,df):
    df_row_number = df.withColumn("row_number",row_number().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
    return df_row_number                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            

# COMMAND ----------

df_new = df_Order
display(df_new)


# COMMAND ----------

obj = window()
df_new = obj.dense_rank(df_new)
df_new = obj.rank(df_new)
df_new = obj.row_number(df_new)
df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Data Writing

# COMMAND ----------

df_Order.write.format("delta").mode("append").save("/Volumes/data_project_cata/default/silver_ext_location/Order/")
# .load(f"/Volumes/data_project_cata/default/bronze_ext_location/Order_output")
# /Volumes/data_project_cata/default/silver_ext_location

# COMMAND ----------

df_Order.write.format("delta").mode("overwrite").saveAsTable('data_project_cata.silver.orders_silver')
