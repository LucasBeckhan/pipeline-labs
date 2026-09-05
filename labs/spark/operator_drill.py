#!/usr/bin/env python3
"""Run all Lab 15 Spark operators against the small raw JSONL fixture."""

from __future__ import annotations

import argparse
import importlib
from datetime import datetime, timezone

from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--implementation",
        default="labs.spark.exercises.operator_exercises",
    )
    parser.add_argument(
        "--input",
        default="/workspace/labs/15-operator-drills/data/events.jsonl",
    )
    args = parser.parse_args()
    operators = importlib.import_module(args.implementation)

    spark = (
        SparkSession.builder.appName("spark-operator-drill")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = spark.read.text(args.input)
        valid = operators.parse_valid_events(raw)
        latest = operators.latest_event_per_id(valid)
        purchases = operators.purchase_revenue(latest)
        metrics = operators.region_category_metrics(latest)
        top = operators.top_categories_per_region(metrics, 1)
        products = spark.createDataFrame(
            [
                ("p1", "brand-old", datetime(2026, 1, 1, tzinfo=timezone.utc)),
                ("p1", "brand-new", datetime(2026, 1, 2, tzinfo=timezone.utc)),
                ("p2", "brand-two", datetime(2026, 1, 1, tzinfo=timezone.utc)),
            ],
            ["product_id", "brand", "updated_at"],
        )
        joined = operators.join_latest_product_dimension(latest, products)

        print("valid=7 latest=6 purchases=4 metrics=5 expected_revenue=6400")
        purchases.orderBy("event_id").show(truncate=False)
        metrics.orderBy("region", "category").show(truncate=False)
        top.orderBy("region").show(truncate=False)
        joined.select("event_id", "product_id", "brand").orderBy("event_id").show(
            truncate=False
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
