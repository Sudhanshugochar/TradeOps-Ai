from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def upsert(spark: SparkSession, df: DataFrame, path: str, keys: list, order_col: str = "ingested_at") -> None:
    """MERGE df into the Delta table at `path`. Only newer rows (by order_col) replace existing ones,
    so re-running or processing an older batch late can never overwrite fresher data."""
    if DeltaTable.isDeltaTable(spark, path):
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(df.alias("s"), cond)
         .whenMatchedUpdateAll(condition=f"s.{order_col} > t.{order_col}")
         .whenNotMatchedInsertAll()
         .execute())
    else:
        df.write.format("delta").save(path)


def append_delta(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("append").save(path)

def overwrite_delta(df: DataFrame, path: str) -> None:
    """Replace a derived (Gold) table with a fresh, fully recomputed version."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path))
