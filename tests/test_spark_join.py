import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession
from labs.spark.join_lab import exercise, latest_dimension


def test_join_fanout_and_strategies():
    spark = (SparkSession.builder.master("local[2]").appName("join-test")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        result = exercise(spark, 100)
        assert result["broken_join"]["rows"] == 110
        assert result["broadcast"]["rows"] == 100
        duplicate = spark.createDataFrame([(1, 1, "a"), (1, 1, "b")],
                                           "product_id long, version long, category string")
        with pytest.raises(ValueError, match="unique"):
            latest_dimension(duplicate)
    finally:
        spark.stop()
