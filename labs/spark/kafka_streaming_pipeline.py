#!/usr/bin/env python3
"""Spark Structured Streaming over Kafka with a deterministic AvailableNow run."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline import enrich, parse_and_validate


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--brokers", default="kafka:9092")
    parser.add_argument("--topic", default="pipeline-events")
    parser.add_argument("--output", default="/workspace/output/spark/kafka")
    parser.add_argument("--checkpoint", default="/workspace/checkpoints/spark/kafka")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=10_000)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("pipeline-lab-spark-kafka")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output = Path(args.output)
    checkpoint = Path(args.checkpoint)
    try:
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.brokers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .option("failOnDataLoss", "true")
            .load()
        )
        raw = kafka.select(
            F.col("value").cast("string").alias("value"),
            "topic", "partition", "offset",
            F.col("timestamp").alias("kafka_ingest_ts"),
        )
        checked = parse_and_validate(raw)

        invalid_query = (
            checked.filter(F.size("errors") > 0)
            .select("raw_json", "errors", "topic", "partition", "offset", "kafka_ingest_ts")
            .writeStream.format("json")
            .outputMode("append")
            .option("path", str(output / "quarantine"))
            .option("checkpointLocation", str(checkpoint / "quarantine"))
            .trigger(availableNow=True)
            .queryName("spark_kafka_quarantine")
            .start()
        )

        deduped = (
            enrich(checked.filter(F.size("errors") == 0))
            .withWatermark("event_ts", "10 minutes")
            .dropDuplicatesWithinWatermark(["event_id"])
        )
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
            .queryName("spark_kafka_metrics")
            .start()
        )
        invalid_query.awaitTermination()
        metrics_query.awaitTermination()
        for query in (invalid_query, metrics_query):
            if query.lastProgress:
                print(query.lastProgress)
        print("available_now_output={0}".format(output))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
