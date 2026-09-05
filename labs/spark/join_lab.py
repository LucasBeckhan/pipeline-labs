#!/usr/bin/env python3
"""Reproduce join fan-out, fix dimension uniqueness, compare physical strategies."""
from __future__ import annotations
import argparse
import json
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def latest_dimension(dimension):
    # Fail ambiguous versions instead of arbitrarily choosing a business value.
    if dimension.groupBy("product_id", "version").count().where("count > 1").take(1):
        raise ValueError("dimension needs unique (product_id, version)")
    order = Window.partitionBy("product_id").orderBy(F.col("version").desc())
    return dimension.withColumn("rn", F.row_number().over(order)).where("rn = 1").drop("rn")


def totals(frame):
    row = frame.agg(F.count("*").alias("rows"), F.sum("amount_cents").alias("cents")).first()
    return {"rows": row.rows, "cents": row.cents or 0}


def exercise(spark, rows=10000):
    if rows <= 0 or rows % 10:
        raise ValueError("rows must be positive and divisible by 10")
    facts = spark.range(rows).select(F.col("id").alias("order_id"),
                                     (F.col("id") % 10).alias("product_id"),
                                     F.lit(100).cast("long").alias("amount_cents"))
    dimension = spark.createDataFrame(
        [(i, 1, "old-" + str(i)) for i in range(10)] + [(0, 2, "new-0")],
        "product_id long, version long, category string",
    )
    wrong = totals(facts.join(dimension, "product_id", "left"))
    assert wrong == {"rows": rows + rows // 10, "cents": (rows + rows // 10) * 100}
    latest = latest_dimension(dimension)
    # Fix the business semantics before choosing a faster physical join.
    merged = facts.hint("merge").join(latest.hint("merge"), "product_id", "left")
    broadcasted = facts.join(F.broadcast(latest), "product_id", "left")
    print("SORT-MERGE candidate physical plan:")
    merged.explain(mode="formatted")
    print("BROADCAST candidate physical plan:")
    broadcasted.explain(mode="formatted")
    merge_totals, broadcast_totals = totals(merged), totals(broadcasted)
    expected = {"rows": rows, "cents": rows * 100}
    assert merge_totals == broadcast_totals == expected
    # Count/sum equality is insufficient; also compare row-level multisets.
    columns = ["order_id", "product_id", "amount_cents", "category", "version"]
    left, right = merged.select(columns), broadcasted.select(columns)
    assert not left.exceptAll(right).unionByName(right.exceptAll(left)).take(1)
    assert latest.where("product_id = 0").first().category == "new-0"
    report = {"fact": expected, "broken_join": wrong,
              "sort_merge": merge_totals, "broadcast": broadcast_totals,
              "row_level_equal": True}
    print(json.dumps(report, indent=2))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10000)
    args = parser.parse_args()
    if args.rows <= 0 or args.rows % 10:
        parser.error("--rows must be positive and divisible by 10")
    spark = (SparkSession.builder.appName("pipeline-join-interview")
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        exercise(spark, args.rows)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
