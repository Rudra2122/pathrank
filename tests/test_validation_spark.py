"""The Spark validation expression must agree with the independent Python validator on every case."""
import shutil

import pytest

from tests.test_correctness_units import CASES, NOW

try:
    import pyspark  # noqa: F401
    OK = shutil.which("java") is not None
except ImportError:
    OK = False


@pytest.mark.skipif(not OK, reason="needs pyspark + java")
def test_spark_validator_matches_python_reference():
    from datetime import datetime, timezone

    from pyspark.sql import SparkSession

    from pathrank.streaming.validation import Rules, parse_envelope, validate, validate_record
    spark = SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC") \
        .config("spark.ui.enabled", "false").getOrCreate()
    try:
        kts = datetime.fromtimestamp(NOW / 1000, tz=timezone.utc)   # tz-aware: container TZ must not matter
        rows = [(b"k", raw, kts, 0, i) for i, (raw, _) in enumerate(CASES)]
        df = spark.createDataFrame(rows, "key BINARY, value BINARY, timestamp TIMESTAMP, partition INT, offset LONG")
        got = {r["offset"]: r["reject_reason"] for r in validate(parse_envelope(df), Rules()).collect()}
        for i, (raw, expected) in enumerate(CASES):
            assert validate_record(raw, NOW, Rules()) == expected
            assert got[i] == expected, (i, raw, got[i], expected)
    finally:
        spark.stop()
