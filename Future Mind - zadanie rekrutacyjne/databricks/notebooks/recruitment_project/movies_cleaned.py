# Databricks notebook source
import pyspark.sql.functions as f
import pyspark.sql.types as t

df = (
    spark.table('recruitmenttask.bronze.movies_raw')
    .withColumn(
        "Metascore"
        ,f.try_to_number(f.col("Metascore"), f.lit("999")).cast(t.IntegerType())
    )
    .withColumn(
        "Released"
        ,f.when(f.col("Released") == "N/A", None).otherwise(f.to_date(f.col("Released"), "dd MMM yyyy"))
    )
    .withColumn(
        "Runtime"
        ,f.when(
            f.col("Runtime") == "N/A"
            ,None
        ).otherwise(
            f.when(
                f.col("Runtime").contains("S")
                ,f.substring_index(
                    f.col("Runtime")
                    ,"S"
                    ,1
                ).cast(t.IntegerType()) / 60
            ).otherwise(
                f.substring_index(
                    f.col("Runtime")
                    ," min"
                    ,1
                )
            )
        ).cast(t.IntegerType())
    )
    .withColumn(
        "imdbRating"
        ,f.try_to_number(f.col("imdbRating"), f.lit("99.9"))
    )
    .withColumn(
        "imdbVotes"
        ,f.try_to_number(f.col("imdbVotes"), f.lit("999,999,990"))
    )
    .na.drop(subset=["Title"])
    .select(
        "Actors"
        ,"Country"
        ,"Director"
        ,"Genre"
        ,"Language"
        ,"Metascore"
        ,"Plot"
        ,"Released"
        ,"Runtime"
        ,"Title"
        ,"Type"
        ,"Writer"
        ,"imdbID"
        ,"imdbRating"
        ,"imdbVotes"
    ).distinct()
)

# df.display()

# COMMAND ----------

df.write.saveAsTable(
    name="recruitmenttask.silver.movies_cleaned"
    ,format="delta"
    ,mode="overwrite"
)