# Databricks notebook source
import pyspark.sql.functions as f
import pyspark.sql.types as t

schema = t.StructType(
    [
        t.StructField("id", t.StringType(), True)
        ,t.StructField("date", t.TimestampType(), True)
        ,t.StructField("title", t.StringType(), True)
        ,t.StructField("revenue", t.IntegerType(), True)
        ,t.StructField("theaters", t.IntegerType(), True)
        ,t.StructField("distributor", t.StringType(), True)
    ]
)

df = (spark.read
        .format("csv")
        .option("header", True)
        .schema(schema)
        .option("databricks.connection", "google_drive_conn")
        # .option("pathGlobFilter", "revenues_per_day (1).csv")
        .load("https://drive.google.com/file/d/1eA-L2E3GCgA3PKtsCFeST-IncpNw5_Yv/view?usp=drive_link")
        .select(
            "id"
            ,"date"
            ,"title"
            ,"revenue"
            ,"theaters"
            ,"distributor"
            # ,"_metadata.file_name"
            # ,"_metadata.file_modification_time"
        )
    )

# df.display()

# COMMAND ----------

df.write.saveAsTable(
    name="recruitmenttask.bronze.revenues_raw"
    ,format="delta"
    ,mode="overwrite"
)