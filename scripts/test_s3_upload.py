"""Write, read back and delete a small object in the Bronze bucket."""
import json
import os
from datetime import datetime, timezone

import boto3
from dotenv import load_dotenv

load_dotenv()

session = boto3.Session(profile_name=os.getenv("AWS_PROFILE", "tradeops"),
                        region_name=os.getenv("AWS_REGION", "ap-south-1"))
s3 = session.client("s3")
bucket = os.environ["S3_BRONZE_BUCKET"]
key = "quarantine/connectivity_test.json"

payload = {"message": "hello from TradeOps AI", "ts": datetime.now(timezone.utc).isoformat()}

s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(payload).encode(),
              ContentType="application/json")
print("uploaded ->", f"s3://{bucket}/{key}")

body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode()
print("read back ->", body)

s3.delete_object(Bucket=bucket, Key=key)
print("cleaned up. S3 connectivity OK")
