#!/usr/bin/env python3
"""Structured Streaming file pipeline: event time, watermark, state, checkpoint."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline import enrich, parse_and_validate


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="/workspace/data/stream/inbox")
    parser.add_argument("--output", default="/workspace/output/spark/streaming")
    parser.add_argument("--checkpoint", default="/workspace/checkpoints/spark/streaming")
    parser.add_argument("--max-files-per-trigger", type=int, default=1)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("pipeline-lab-spark-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output = Path(args.output)
    checkpoint = Path(args.checkpoint)

    try:
        raw = (
            spark.readStream.format("text")
            .option("maxFilesPerTrigger", args.max_files_per_trigger)
            .load(args.input)
        )
        checked = parse_and_validate(raw)

        quarantine_query = (
            checked.filter(F.size("errors") > 0)
            .select("raw_json", "source_file", "errors")
            .writeStream.format("json")
            .outputMode("append")
            .option("path", str(output / "quarantine"))
            .option("checkpointLocation", str(checkpoint / "quarantine"))
            .trigger(availableNow=True)
            .queryName("spark_quarantine")
            .start()
        )

        valid = enrich(checked.filter(F.size("errors") == 0)).withWatermark(
            "event_ts", "10 minutes"
        )
        # Streaming dedup keeps the first event observed inside watermark state.
        # The generated duplicate has identical business fields, so metrics remain stable.
        deduped = valid.dropDuplicatesWithinWatermark(["event_id"])
        metrics = (
            deduped.groupBy(
                F.window("event_ts", "5 minutes").alias("event_window"),
                "region",
                "category",
            )
            .agg(
                F.count("*").alias("event_count"),
                F.approx_count_distinct("user_id").alias("approx_unique_users"),
                F.sum("revenue_cents").alias("gross_revenue_cents"),
            )
            .select(
                F.col("event_window.start").alias("window_start"),
                F.col("event_window.end").alias("window_end"),
                "region",
                "category",
                "event_count",
                "approx_unique_users",
                "gross_revenue_cents",
            )
        )
        metrics_query = (
            metrics.writeStream.format("parquet")
            .outputMode("append")
            .option("path", str(output / "metrics"))
            .option("checkpointLocation", str(checkpoint / "metrics"))
            .trigger(availableNow=True)
            .queryName("spark_five_minute_metrics")
            .start()
        )

        quarantine_query.awaitTermination()
        metrics_query.awaitTermination()
        for query in (quarantine_query, metrics_query):
            if query.lastProgress:
                print(json.dumps(query.lastProgress, indent=2, default=str))
        print("streaming_output={0}".format(output))
        print("checkpoint={0}".format(checkpoint))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
