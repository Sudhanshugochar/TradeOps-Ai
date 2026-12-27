from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def read_json_batches(spark: SparkSession, paths: list) -> DataFrame:
    """Read Bronze data.json files (each holds a JSON array) and tag rows with their batch_id."""
    df = spark.read.option("multiLine", True).json(paths)
    return df.withColumn("batch_id", F.regexp_extract(F.input_file_name(), r"batch_id=([^/]+)/", 1))
