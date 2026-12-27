"""One place that builds the Spark session (Delta Lake + S3 access).

On Databricks you would not call this: a ready-made `spark` already exists there.
"""
import os

from pyspark.sql import SparkSession


def get_spark(app_name: str = "tradeops") -> SparkSession:
    from delta import configure_spark_with_delta_pip  # imported here so unit tests need no Delta jars

    region = os.getenv("AWS_REGION", "ap-south-1")
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.profile.ProfileCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
    )
    spark = configure_spark_with_delta_pip(
        builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
