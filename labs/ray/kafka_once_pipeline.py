#!/usr/bin/env python3
"""Ray Data bounded Kafka ingestion (explicitly not a real-time stream job)."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import ray


def decode_message(row):
    event = json.loads(bytes(row["value"]).decode("utf-8"))
    event["kafka_topic"] = row["topic"]
    event["kafka_partition"] = row["partition"]
    event["kafka_offset"] = row["offset"]
    return event


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--brokers", default="kafka:9092")
    parser.add_argument("--topic", default="pipeline-events")
    parser.add_argument("--output", default="/workspace/output/ray/kafka-once")
    parser.add_argument("--address", default=os.environ.get("RAY_ADDRESS"))
    parser.add_argument(
        "--timeout-ms", type=int, default=None,
        help="optional experiment: a finite timeout may return a partial snapshot",
    )
    args = parser.parse_args()
    if args.timeout_ms is not None and args.timeout_ms <= 0:
        parser.error("--timeout-ms must be positive when specified")
    if Path(args.output).exists():
        raise FileExistsError("Choose a new --output for each Kafka snapshot: " + args.output)

    ray.init(address=args.address or None)
    try:
        messages = ray.data.read_kafka(
            topics=args.topic,
            bootstrap_servers=args.brokers,
            trigger="once",
            start_offset="earliest",
            end_offset="latest",
            timeout_ms=args.timeout_ms,
        )
        events = messages.map(decode_message).materialize()
        events.write_parquet(args.output)
        print("bounded_records={0}".format(events.count()))
        if args.timeout_ms is not None:
            print("WARNING: a finite timeout can return partial partitions before the captured offsets.")
        else:
            print("Read through the captured latest offsets; no watermark or persistent stream state.")
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
