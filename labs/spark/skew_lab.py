#!/usr/bin/env python3
"""Observe shuffle skew, then mitigate it with deterministic key salting."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def partition_counts(frame):
    return (
        frame.withColumn("partition_id", F.spark_partition_id())
        .groupBy("partition_id")
        .count()
        .orderBy("partition_id")
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--salts", type=int, default=16)
    args = parser.parse_args()
    if args.rows <= 0 or args.salts <= 0:
        parser.error("--rows and --salts must be positive")

    spark = (
        SparkSession.builder.appName("pipeline-lab-spark-skew")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        events = spark.range(args.rows).select(
            "id",
            F.when(F.col("id") % 10 != 0, F.lit("hot"))
            .otherwise(F.concat(F.lit("cold-"), F.col("id") % 100))
            .alias("key"),
            (F.col("id") % 100).cast("double").alias("value"),
        )
        shuffled = events.repartition(8, "key")
        print("skewed_partition_counts")
        partition_counts(shuffled).show(20, truncate=False)

        salted = events.withColumn(
            "salt", F.pmod(F.xxhash64("id"), F.lit(args.salts))
        ).repartition(8, "key", "salt")
        print("salted_partition_counts")
        partition_counts(salted).show(20, truncate=False)

        two_stage = (
            salted.groupBy("key", "salt")
            .agg(F.sum("value").alias("partial_sum"))
            .groupBy("key")
            .agg(F.sum("partial_sum").alias("total"))
        )
        two_stage.explain(mode="formatted")
        print("result_keys={0}".format(two_stage.count()))
        baseline = events.groupBy("key").agg(F.sum("value").alias("total"))
        mismatches = two_stage.exceptAll(baseline).unionByName(baseline.exceptAll(two_stage))
        if mismatches.take(1):
            raise AssertionError("Salting changed the aggregation result")
        print("salting_preserves_sums=True")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
