# Databricks notebook source
datasets = [
    {"file_name": "Order"},
    {"file_name": "Product"},
    {"file_name": "Region"},
    {"file_name": "Customer"}
]

dbutils.jobs.taskValues.set(key="output_datasets", value=datasets)


# COMMAND ----------

# dbutils.jobs.taskvalues.get("output_datasets", datasets )
