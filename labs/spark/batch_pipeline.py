#!/usr/bin/env python3
"""Bronze/silver/gold Spark batch pipeline with quality and deduplication."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from pipeline import build_batch_tables


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="/workspace/data/generated")
    parser.add_argument("--output", default="/workspace/output/spark/batch")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("pipeline-lab-spark-batch")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = spark.read.text(args.input)
        tables = build_batch_tables(raw)
        output = Path(args.output)
        for name in ("bronze", "quarantine", "silver", "gold"):
            path = str(output / name)
            tables[name].write.mode("overwrite").parquet(path)
            print("{0}_rows={1} path={2}".format(name, tables[name].count(), path))

        print("physical_plan_for_gold")
        tables["gold"].explain(mode="formatted")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
