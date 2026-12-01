# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

import pyspark.sql.functions as f
import pyspark.sql.types as t
from urllib.parse import urlencode
import requests
import json

schema = t.StructType(
    [
        t.StructField("Actors", t.StringType(), True)
        ,t.StructField("Awards", t.StringType(), True)
        ,t.StructField("BoxOffice", t.StringType(), True)
        ,t.StructField("Country", t.StringType(), True)
        ,t.StructField("DVD", t.StringType(), True)
        ,t.StructField("Director", t.StringType(), True)
        ,t.StructField("Genre", t.StringType(), True)
        ,t.StructField("Language", t.StringType(), True)
        ,t.StructField("Metascore", t.StringType(), True)
        ,t.StructField("Plot", t.StringType(), True)
        ,t.StructField("Poster", t.StringType(), True)
        ,t.StructField("Production", t.StringType(), True)
        ,t.StructField("Rated", t.StringType(), True)
        ,t.StructField("Ratings", t.ArrayType(t.MapType(t.StringType(), t.StringType())), True)
        ,t.StructField("Released", t.StringType(), True)
        ,t.StructField("Response", t.StringType(), True)
        ,t.StructField("Runtime", t.StringType(), True)
        ,t.StructField("Title", t.StringType(), True)
        ,t.StructField("Type", t.StringType(), True)
        ,t.StructField("Website", t.StringType(), True)
        ,t.StructField("Writer", t.StringType(), True)
        ,t.StructField("Year", t.StringType(), True)
        ,t.StructField("imdbID", t.StringType(), True)
        ,t.StructField("imdbRating", t.StringType(), True)
        ,t.StructField("imdbVotes", t.StringType(), True)
        ,t.StructField("Error", t.StringType(), True)
        ,t.StructField("totalSeasons", t.StringType(), True)
        ,t.StructField("SourceTitle", t.StringType(), True)
    ]
)

titles = (
    spark.table("recruitmenttask.silver.revenues_cleaned")
    .withColumn("title_clean", f.upper(f.col("title_clean")))
    .select("title_clean")
    .distinct()
).collect()

api_url_list = []

for i in range(len(titles)):
    api_url = f"{omdb_api_base_url}?{urlencode({"apikey" : apikeys[i%len(apikeys)], 't': titles[i]['title_clean']})}"
    api_url_list.append((api_url, titles[i]['title_clean']))

movie_list = []

for url, title_in_source in api_url_list:
    res = requests.get(url)
    if res.status_code != 200:
        print(f"Error: {res.status_code} - {res.text} ({title_in_source})")
        continue
    data_dict = json.loads(res.text)
    data_dict["SourceTitle"] = title_in_source
    movie_list.append(data_dict)

df = spark.createDataFrame(data=movie_list, schema=schema)

# df.display()

# COMMAND ----------


df.write.saveAsTable(
    name="recruitmenttask.bronze.movies_raw"
    ,format="delta"
    ,mode="overwrite"
)