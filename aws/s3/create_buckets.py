"""Create the Bronze/Silver/Gold S3 buckets with secure defaults.

Run from the project root:  python aws/s3/create_buckets.py
Safe to re-run: buckets you already own are left alone.
"""
import os
import sys

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

REGION = os.getenv("AWS_REGION", "ap-south-1")
PROFILE = os.getenv("AWS_PROFILE", "tradeops")
UNIQUE_ID = os.getenv("S3_UNIQUE_ID")

if not UNIQUE_ID:
    sys.exit("Set S3_UNIQUE_ID in your .env first (e.g. sud-7k2x).")

BUCKETS = {layer: f"tradeops-{layer}-{UNIQUE_ID}" for layer in ("bronze", "silver", "gold")}

# S3 has no real folders; these zero-byte markers just make the layout visible in the console.
PREFIXES = {
    "bronze": ["commodity_prices/", "weather/", "shipments/", "suppliers/",
               "trade_data/", "market_news/", "documents/", "quarantine/"],
    "silver": ["commodity_prices/", "weather_observations/", "weather_forecasts/",
               "shipments/", "shipment_events/", "suppliers/", "ports/",
               "trade_data/", "market_news/"],
    "gold": ["commodity_analytics/", "shipment_analytics/", "weather_risk/",
             "supplier_performance/", "operational_risk/", "cargo_exposure/",
             "ml_features/", "ml_predictions/", "executive_metrics/", "business_reports/"],
}

session = boto3.Session(profile_name=PROFILE, region_name=REGION)
s3 = session.client("s3")


def create_bucket(name: str) -> None:
    try:
        # us-east-1 is the only region that must NOT send a LocationConstraint
        if REGION == "us-east-1":
            s3.create_bucket(Bucket=name)
        else:
            s3.create_bucket(Bucket=name,
                             CreateBucketConfiguration={"LocationConstraint": REGION})
        print(f"  created  {name}")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code == "BucketAlreadyOwnedByYou":
            print(f"  exists   {name}")
        elif code == "BucketAlreadyExists":
            sys.exit(f"'{name}' is taken by someone else. Change S3_UNIQUE_ID and retry.")
        else:
            raise


def secure_bucket(name: str) -> None:
    s3.put_public_access_block(
        Bucket=name,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True, "IgnorePublicAcls": True,
            "BlockPublicPolicy": True, "RestrictPublicBuckets": True,
        },
    )
    s3.put_bucket_encryption(
        Bucket=name,
        ServerSideEncryptionConfiguration={
            "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]
        },
    )
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={"Status": "Enabled"})


def main() -> None:
    for layer, name in BUCKETS.items():
        print(f"[{layer}]")
        create_bucket(name)
        secure_bucket(name)
        for prefix in PREFIXES[layer]:
            s3.put_object(Bucket=name, Key=prefix)
    print("\nDone. Buckets:", ", ".join(BUCKETS.values()))


if __name__ == "__main__":
    main()
