import pytest
import json

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from labs.spark.pipeline import build_batch_tables, parse_and_validate


def test_batch_quality_dedup_and_revenue(tmp_path):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("spark-pipeline-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        lines = [
            '{"schema_version":1,"event_id":"e1","user_id":"u1","event_type":"purchase","product_id":"p1","category":"books","price_cents":1000,"quantity":2,"event_time":"2026-01-01T00:01:00.000Z","ingest_time":"2026-01-01T00:02:00.000Z","region":"ap-east"}',
            '{"schema_version":1,"event_id":"e1","user_id":"u1","event_type":"purchase","product_id":"p1","category":"books","price_cents":1200,"quantity":2,"event_time":"2026-01-01T00:01:00.000Z","ingest_time":"2026-01-01T00:03:00.000Z","region":"ap-east"}',
            '{"schema_version":1,"event_id":"bad","user_id":"u2","event_type":"mystery","product_id":"p2","category":"books","price_cents":100,"quantity":1,"event_time":"2026-01-01T00:01:00.000Z","ingest_time":"2026-01-01T00:02:00.000Z","region":"ap-east"}',
        ]
        raw = spark.createDataFrame([(line,) for line in lines], ["value"])
        tables = build_batch_tables(raw)
        assert tables["quarantine"].count() == 1
        assert tables["silver"].count() == 1
        row = tables["gold"].collect()[0]
        assert row.event_count == 1
        assert row.gross_revenue_cents == 2400
        bad_timestamp = json.loads(lines[0])
        bad_timestamp["event_time"] = "this is not a timestamp"
        invalid_raw = spark.createDataFrame([(json.dumps(bad_timestamp),)], ["value"])
        # Under Spark 4's default ANSI mode, the row is quarantined, not thrown.
        assert "invalid_event_time" in parse_and_validate(invalid_raw).collect()[0].errors
    finally:
        spark.stop()
