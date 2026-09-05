#!/usr/bin/env python3
"""Inspect Lab 02 outputs and check count/revenue invariants."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="/workspace/output/spark/batch")
    parser.add_argument(
        "--reference", default="/workspace/output/reference/manifest.json"
    )
    return parser.parse_args()


def read_tables(spark: SparkSession, output: Path) -> Dict[str, DataFrame]:
    tables: Dict[str, DataFrame] = {}
    for name in ("bronze", "quarantine", "silver", "gold"):
        path = output / name
        if not path.exists():
            raise FileNotFoundError(
                "missing {0}; run make spark-batch first".format(path)
            )
        tables[name] = spark.read.parquet(str(path))
    return tables


def main() -> None:
    args = parse_args()
    reference_path = Path(args.reference)
    if not reference_path.is_file():
        raise FileNotFoundError(
            "missing {0}; run make reference first".format(reference_path)
        )

    reference = json.loads(reference_path.read_text(encoding="utf-8"))
    spark = (
        SparkSession.builder.appName("pipeline-lab-spark-batch-inspect")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        tables = read_tables(spark, Path(args.output))
        counts = {name: frame.count() for name, frame in tables.items()}
        gold_totals = tables["gold"].agg(
            F.sum("event_count").alias("events"),
            F.sum("gross_revenue_cents").alias("revenue"),
        ).first()

        actual = {
            "physical_records": counts["bronze"],
            "invalid_records": counts["quarantine"],
            "valid_records_before_dedup": counts["bronze"]
            - counts["quarantine"],
            "valid_records_after_dedup": counts["silver"],
            "duplicate_valid_records_removed": counts["bronze"]
            - counts["quarantine"]
            - counts["silver"],
            "gold_groups": counts["gold"],
            "gold_event_count": int(gold_totals.events or 0),
            "gold_revenue_cents": int(gold_totals.revenue or 0),
        }
        expected = {
            "physical_records": int(reference["physical_records"]),
            "invalid_records": int(reference["invalid_records"]),
            "valid_records_before_dedup": int(
                reference["valid_records_before_dedup"]
            ),
            "valid_records_after_dedup": int(
                reference["valid_records_after_dedup"]
            ),
            "gold_groups": len(reference["metrics"]),
            "gold_event_count": sum(
                int(row["event_count"]) for row in reference["metrics"]
            ),
            "gold_revenue_cents": sum(
                int(row["gross_revenue_cents"])
                for row in reference["metrics"]
            ),
        }

        failures: List[str] = []
        for key, expected_value in expected.items():
            if actual[key] != expected_value:
                failures.append(
                    "{0}: expected {1}, got {2}".format(
                        key, expected_value, actual[key]
                    )
                )
        if actual["gold_event_count"] != actual["valid_records_after_dedup"]:
            failures.append("gold event total does not equal silver row count")

        print("LAB02_SUMMARY " + json.dumps(actual, sort_keys=True))
        print("\nQUARANTINE_ERROR_COUNTS")
        (
            tables["quarantine"]
            .select(F.explode("errors").alias("reason"))
            .groupBy("reason")
            .count()
            .orderBy(F.desc("count"), "reason")
            .show(truncate=False)
        )

        print("VALID_DUPLICATE_EVENT_IDS_BEFORE_DEDUP")
        (
            tables["bronze"]
            .filter(F.size("errors") == 0)
            .groupBy("event_id")
            .count()
            .filter(F.col("count") > 1)
            .orderBy(F.desc("count"), "event_id")
            .show(5, truncate=False)
        )

        print("PURCHASE_REVENUE_EXAMPLES_FROM_SILVER")
        (
            tables["silver"]
            .filter(F.col("event_type") == "purchase")
            .select("event_id", "price_cents", "quantity", "revenue_cents")
            .orderBy("event_id")
            .show(5, truncate=False)
        )

        print("FIRST_GOLD_GROUPS")
        (
            tables["gold"]
            .orderBy("window_start", "region", "category")
            .show(10, truncate=False)
        )

        if failures:
            print("LAB02_CHECK FAILED " + json.dumps(failures, ensure_ascii=False))
            raise SystemExit(1)
        print("LAB02_CHECK PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
