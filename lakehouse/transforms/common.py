from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def latest_per_key(df: DataFrame, keys: list, columns: list) -> DataFrame:
    """Keep one row per business key: the one from the most recently ingested batch."""
    w = Window.partitionBy(*keys).orderBy(F.col("ingested_at").desc(), F.col("batch_id").desc())
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1).drop("_rn")
              .withColumn("silver_loaded_at", F.current_timestamp())
              .select(*columns, "silver_loaded_at"))
