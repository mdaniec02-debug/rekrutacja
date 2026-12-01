# Databricks notebook source
import pyspark.sql.functions as f

df = spark.table("recruitmenttask.silver.movies_cleaned")

df = (
    df.withColumn(
        "Actor"
        ,f.explode(f.split(f.col("Actors"), ", "))
    ).select("Actor", "Title").distinct()
)

# df.display()

# COMMAND ----------

df.write.saveAsTable(
    name="recruitmenttask.gold.movie_actors"
    ,format="delta"
    ,mode="overwrite"
)