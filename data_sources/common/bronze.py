"""Write raw batches to the S3 Bronze layer with a manifest.

Layout:
  <dataset>/ingestion_date=YYYY-MM-DD/batch_id=<id>/data.json
  <dataset>/ingestion_date=YYYY-MM-DD/batch_id=<id>/_manifest.json   (written last)
"""
import json
import os
import uuid
from datetime import datetime, timezone

import boto3
from dotenv import load_dotenv

load_dotenv()


def _s3_client():
    # Locally we use the named profile; in other environments boto3 falls back to its default chain.
    session = boto3.Session(profile_name=os.getenv("AWS_PROFILE") or None,
                            region_name=os.getenv("AWS_REGION", "ap-south-1"))
    return session.client("s3")


def upload_raw_batch(dataset: str, source: str, payload, source_ref: str = "",
                     record_count: int | None = None, status: str = "success") -> dict:
    bucket = os.environ["S3_BRONZE_BUCKET"]
    now = datetime.now(timezone.utc)
    batch_id = f"{dataset}-{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    prefix = f"{dataset}/ingestion_date={now:%Y-%m-%d}/batch_id={batch_id}"

    if record_count is None:
        record_count = len(payload) if isinstance(payload, (list, dict)) else 1

    manifest = {
        "batch_id": batch_id,
        "dataset": dataset,
        "source": source,
        "source_ref": source_ref,
        "ingestion_timestamp": now.isoformat(),
        "record_count": record_count,
        "processing_status": status,
        "data_key": f"{prefix}/data.json",
    }

    s3 = _s3_client()
    s3.put_object(Bucket=bucket, Key=f"{prefix}/data.json",
                  Body=json.dumps(payload).encode("utf-8"), ContentType="application/json")
    s3.put_object(Bucket=bucket, Key=f"{prefix}/_manifest.json",
                  Body=json.dumps(manifest).encode("utf-8"), ContentType="application/json")
    return manifest
