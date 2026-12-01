# Databricks notebook source
import pyspark.sql.functions as f

df = (
    spark.table("recruitmenttask.bronze.revenues_raw")
    .withColumn("date", f.to_date(f.col("date"), "dd/mm/yyyy"))
    .withColumn(
        "title"
        ,f.when(
            f.regexp_extract(
                f.col("title")
                ,r"[0-9][0-9]th Anniversary"
                ,0
            ) != ""
            ,f.substring_index(
                f.col("title")
                ,f.when(
                    f.regexp_extract(
                        f.col("title")
                        ,r"[0-9][0-9]th Anniversary"
                        ,0
                    ) == f.lit("")
                    ,f.regexp_extract(
                        f.col("title")
                        ,r"[0-9]th Anniversary"
                        ,0
                    )
                ).otherwise(
                    f.regexp_extract(
                        f.col("title")
                        ,r"[0-9][0-9]th Anniversary", 0
                    )
                )
                ,1
            )
        ).otherwise(
            f.when(
                f.substring_index(
                    f.col("title")
                    ,f.regexp_extract(
                        f.col("title")
                        ,r"[0-9][0-9][0-9][0-9] Re-release"
                        ,0
                    )
                    ,1
                ) != ""
                ,f.substring_index(
                    f.col("title")
                    ,f.regexp_extract(
                        f.col("title")
                        ,r"[0-9][0-9][0-9][0-9] Re-release"
                        ,0
                    )
                    ,1
                )
            ).otherwise(
                f.col("title")
            )
        )
    ).select(
        "date"
        ,"title"
        ,"revenue"
        ,"theaters"
        ,"distributor"
    )
)

df.display()

# COMMAND ----------

df.write.saveAsTable(
    name="recruitmenttask.silver.revenues_cleaned"
    ,format="delta"
    ,mode="overwrite"
)