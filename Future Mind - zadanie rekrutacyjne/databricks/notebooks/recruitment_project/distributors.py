# Databricks notebook source
df = (
    spark.table("recruitmenttask.bronze.revenues_raw")
    .select("distributor")
    .distinct()
)

# df.display()

# COMMAND ----------

df.write.saveAsTable(
    name="recruitmenttask.silver.distributors"
    ,format="delta"
    ,mode="overwrite"
)