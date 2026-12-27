import json

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from lakehouse import batches  # noqa: E402


class FakeBody:
    def __init__(self, data):
        self._data = data

    def read(self):
        return self._data


class FakeS3:
    def __init__(self, objects):
        self.objects = objects

    def get_paginator(self, name):
        objs = self.objects

        class P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for k in objs if k.startswith(Prefix)]}
        return P()

    def get_object(self, Bucket, Key):
        return {"Body": FakeBody(self.objects[Key])}


def _manifest(batch_id, status="success"):
    return json.dumps({"batch_id": batch_id, "dataset": "commodity_prices", "source": "eia",
                       "source_ref": "x", "ingestion_timestamp": "2026-12-22T07:05:02.123456+00:00",
                       "record_count": 5, "processing_status": status,
                       "data_key": f"commodity_prices/d/batch_id={batch_id}/data.json"}).encode()


def test_load_manifests_finds_underscore_manifests(monkeypatch):
    objs = {
        "commodity_prices/d/batch_id=a/_manifest.json": _manifest("a"),
        "commodity_prices/d/batch_id=a/data.json": b"[]",
        "weather/d/batch_id=w/_manifest.json": _manifest("w"),
    }
    monkeypatch.setenv("S3_BRONZE_BUCKET", "b")
    monkeypatch.setattr(batches, "_s3_client", lambda: FakeS3(objs))
    got = batches.load_manifests("commodity_prices")
    assert [m["batch_id"] for m in got] == ["a"]


def test_manifest_rows_fit_schema():
    spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    m = json.loads(_manifest("a"))
    rows = [{f: m.get(f) for f in batches.MANIFEST_SCHEMA.fieldNames()}]
    df = spark.createDataFrame(rows, schema=batches.MANIFEST_SCHEMA)
    r = df.collect()[0]
    assert r.batch_id == "a" and r.record_count == 5 and r.processing_status == "success"
