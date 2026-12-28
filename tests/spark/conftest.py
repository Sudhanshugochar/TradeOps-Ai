import json

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture
def spark():
    """Always returns a live local session (getOrCreate makes a new one if another test stopped it)."""
    return (SparkSession.builder.master("local[1]").appName("tests")
            .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


@pytest.fixture
def write_batch(tmp_path):
    """Write a fake Bronze data.json into .../batch_id=<id>/ and return its path."""
    def _write(dataset, batch_id, payload):
        d = tmp_path / dataset / "ingestion_date=2026-12-22" / f"batch_id={batch_id}"
        d.mkdir(parents=True)
        f = d / "data.json"
        f.write_text(json.dumps(payload))
        return str(f)
    return _write
