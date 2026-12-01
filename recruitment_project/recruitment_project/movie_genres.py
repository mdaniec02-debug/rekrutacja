# Databricks notebook source
import pyspark.sql.functions as f

df = spark.table("recruitmenttask.silver.movies_cleaned")

df = (
    df.withColumn(
        "Genre"
        ,f.explode(f.split(f.col("Genre"), ", "))
    ).select("Genre", "Title").distinct()
)

df.display()

# COMMAND ----------

df.write.saveAsTable(
    name="recruitmenttask.gold.movie_genres"
    ,format="delta"
    ,mode="overwrite"
)