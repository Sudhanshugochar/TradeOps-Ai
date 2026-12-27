"""Pure DataFrame transforms for commodity prices (no S3 or Delta needed, so easy to unit test)."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SILVER_COLUMNS = [
    "commodity_id", "benchmark", "source", "series_id", "observation_date", "price",
    "currency", "measurement_unit", "frequency", "batch_id", "ingested_at", "silver_loaded_at",
]


def transform_eia(raw: DataFrame) -> DataFrame:
    """Flatten raw EIA responses: record -> pages -> data rows."""
    pages = raw.select(F.col("series_config").alias("cfg"), "batch_id",
                       F.explode("pages").alias("page"))
    rows = pages.select("cfg", "batch_id", F.explode_outer("page.response.data").alias("d"))
    return rows.select(
        "batch_id",
        F.lit("eia").alias("source"),
        F.col("cfg.series").alias("series_id"),
        F.col("cfg.commodity_id").alias("commodity_id"),
        F.col("cfg.benchmark").alias("benchmark"),
        F.col("cfg.currency").alias("currency"),
        F.col("cfg.unit").alias("measurement_unit"),
        F.col("cfg.frequency").alias("frequency"),
        F.to_date(F.col("d.period")).alias("observation_date"),
        F.col("d.value").cast("double").alias("price"),
        F.col("d.value").cast("string").alias("raw_value"),
    )


def transform_fred(raw: DataFrame) -> DataFrame:
    """Flatten raw FRED responses. FRED uses '.' for a missing value."""
    obs = raw.select(F.col("series_config").alias("cfg"), "batch_id",
                     F.explode_outer("observations.observations").alias("o"))
    return obs.select(
        "batch_id",
        F.lit("fred").alias("source"),
        F.col("cfg.series_id").alias("series_id"),
        F.col("cfg.commodity_id").alias("commodity_id"),
        F.col("cfg.benchmark").alias("benchmark"),
        F.col("cfg.currency").alias("currency"),
        F.col("cfg.unit").alias("measurement_unit"),
        F.col("cfg.frequency").alias("frequency"),
        F.to_date(F.col("o.date")).alias("observation_date"),
        F.when(F.col("o.value") == ".", F.lit(None).cast("double"))
         .otherwise(F.col("o.value").cast("double")).alias("price"),
        F.col("o.value").cast("string").alias("raw_value"),
    )


def validate(df: DataFrame) -> DataFrame:
    """Add reject_reason (NULL = row is valid).
    Rule: prices must be positive. (WTI briefly went negative in April 2020; our window starts later.)"""
    reason = (F.when(F.col("observation_date").isNull(), "missing_or_invalid_date")
               .when(F.col("price").isNull(), "missing_price")
               .when(F.col("price") <= 0, "non_positive_price"))
    return df.withColumn("reject_reason", reason)


def dedupe_latest(df: DataFrame) -> DataFrame:
    """Keep one row per (series_id, observation_date): the one from the most recent batch."""
    w = Window.partitionBy("series_id", "observation_date").orderBy(
        F.col("ingested_at").desc(), F.col("batch_id").desc())
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1).drop("_rn")
              .withColumn("silver_loaded_at", F.current_timestamp())
              .select(*SILVER_COLUMNS))
