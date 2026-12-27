"""S3 path helpers for the three lake layers (bucket names come from .env)."""
import os


def _bucket(layer: str) -> str:
    return os.environ[f"S3_{layer.upper()}_BUCKET"]


def bronze_path(key: str = "") -> str:
    return f"s3a://{_bucket('bronze')}/{key}"


def silver_path(key: str = "") -> str:
    return f"s3a://{_bucket('silver')}/{key}"


def gold_path(key: str = "") -> str:
    return f"s3a://{_bucket('gold')}/{key}"
