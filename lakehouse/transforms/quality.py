"""Gold data quality checks: pure functions, no S3 or Delta needed."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def quality_metrics(df: DataFrame, keys: list, ranges: dict | None = None) -> dict:
    """Count rows, null keys, duplicate keys and out-of-range values."""
    ranges = ranges or {}
    rows = df.count()
    null_keys = df.filter(F.greatest(*[F.col(k).isNull().cast("int") for k in keys]) == 1).count() \
        if len(keys) > 1 else df.filter(F.col(keys[0]).isNull()).count()
    duplicate_keys = (df.groupBy(*keys).count().filter(F.col("count") > 1).count())
    out_of_range = 0
    for col, (lo, hi) in ranges.items():
        out_of_range += df.filter(F.col(col).isNotNull() & ~F.col(col).between(lo, hi)).count()
    critical = null_keys + duplicate_keys + out_of_range
    return {"rows": rows, "null_keys": null_keys, "duplicate_keys": duplicate_keys,
            "out_of_range": out_of_range, "passed": critical == 0 and rows > 0}
