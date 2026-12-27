"""Peek at a Delta table in S3.   Usage: python scripts/inspect_delta.py silver commodity_prices"""
import sys

from pyspark.sql import functions as F

from lakehouse.paths import bronze_path, gold_path, silver_path
from lakehouse.spark_session import get_spark

layer, table = sys.argv[1], sys.argv[2]
path = {"bronze": bronze_path, "silver": silver_path, "gold": gold_path}[layer](table)
spark = get_spark("inspect")
df = spark.read.format("delta").load(path)
print("path:", path)
df.printSchema()
print("rows:", df.count())
if "series_id" in df.columns and "observation_date" in df.columns:
    (df.groupBy("series_id", "commodity_id", "frequency")
       .agg(F.count("*").alias("rows"), F.min("observation_date").alias("first"),
            F.max("observation_date").alias("last"), F.round(F.avg("price"), 2).alias("avg_price"))
       .orderBy("series_id").show(truncate=False))
else:
    df.show(10, truncate=False)
