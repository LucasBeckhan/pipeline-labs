#!/usr/bin/env python3
"""Generate deterministic clickstream/order events as JSON Lines or to Kafka."""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.event_model import isoformat_z  # noqa: E402


CATEGORIES = ["books", "electronics", "fashion", "sports"]
REGIONS = ["ap-east", "ap-south", "eu-west", "us-east"]
EVENT_TYPES = ["view", "view", "view", "cart", "purchase"]


def build_records(
    count: int,
    seed: int,
    duplicate_rate: float,
    invalid_rate: float,
    late_rate: float,
) -> List[Dict[str, Any]]:
    """Build ``count`` logical events plus any injected duplicate records."""

    rng = random.Random(seed)
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    records: List[Dict[str, Any]] = []

    for index in range(count):
        # Synthetic event-time replay, not wall-clock production timestamps.
        # Normal events arrive 5-45 seconds after occurrence; injected late
        # events arrive much later. Never imply ingestion preceded occurrence.
        ingest_time = base + timedelta(seconds=index * 3 + 25)
        event_time = base + timedelta(seconds=index * 3 + rng.randint(-20, 20))
        if rng.random() < late_rate:
            event_time -= timedelta(minutes=rng.randint(12, 30))

        event_type = rng.choice(EVENT_TYPES)
        category = rng.choice(CATEGORIES)
        price_cents = rng.randint(500, 25_000)
        event: Dict[str, Any] = {
            "schema_version": 1,
            "event_id": "evt-{0:08d}".format(index),
            "user_id": "user-{0:05d}".format(rng.randrange(max(10, count // 8))),
            "event_type": event_type,
            "product_id": "product-{0:04d}".format(rng.randrange(500)),
            "category": category,
            "price_cents": price_cents,
            "quantity": rng.randint(1, 4),
            "event_time": isoformat_z(event_time),
            "ingest_time": isoformat_z(ingest_time),
            "region": rng.choice(REGIONS),
        }

        if rng.random() < invalid_rate:
            defect = rng.choice(["event_type", "price_cents", "quantity", "user_id"])
            if defect == "event_type":
                event[defect] = "mystery"
            elif defect == "price_cents":
                event[defect] = -1
            elif defect == "quantity":
                event[defect] = 0
            else:
                event[defect] = ""

        records.append(event)
        if rng.random() < duplicate_rate:
            duplicate = dict(event)
            duplicate["ingest_time"] = isoformat_z(ingest_time + timedelta(seconds=1))
            records.append(duplicate)

    return records


def chunks(records: List[Dict[str, Any]], partitions: int) -> Iterable[List[Dict[str, Any]]]:
    size = max(1, (len(records) + partitions - 1) // partitions)
    for start in range(0, len(records), size):
        yield records[start : start + size]


def write_jsonl(
    records: List[Dict[str, Any]],
    output: Path,
    partitions: int,
    metadata: Optional[Dict[str, Any]] = None,
) -> None:
    # Only replace files that this generator owns. A typo such as --output .
    # must never recursively erase a repository or an unrelated data folder.
    if output.is_symlink():
        raise ValueError("Refusing a symlink output directory: {0}".format(output))
    resolved = output.resolve()
    if resolved == ROOT or resolved in ROOT.parents or resolved == Path.home():
        raise ValueError("Refusing a broad output directory: {0}".format(resolved))
    if output.exists():
        entries = list(output.iterdir())
        if entries:
            marker = output / "_generation-manifest.json"
            if not marker.is_file() or marker.is_symlink():
                raise ValueError("Output is not an empty or generator-managed directory")
            previous = json.loads(marker.read_text(encoding="utf-8"))
            if previous.get("format") != "jsonlines" or not re.fullmatch(
                r"[0-9a-f]{64}", str(previous.get("records_sha256", ""))
            ):
                raise ValueError("Output has no recognized generator manifest")
            if any(
                entry.is_symlink()
                or not entry.is_file()
                or (
                    entry.name != marker.name
                    and not re.fullmatch(r"events-\d{5,}\.jsonl", entry.name)
                )
                for entry in entries
            ):
                raise ValueError("Output contains unrelated files; choose a fresh directory")
            for entry in entries:
                entry.unlink()
            print("Replacing {0} generator-owned files in {1}".format(len(entries), resolved))
    output.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    written_partitions = 0
    for index, batch in enumerate(chunks(records, partitions)):
        written_partitions += 1
        path = output / "events-{0:05d}.jsonl".format(index)
        with path.open("w", encoding="utf-8") as handle:
            for record in batch:
                encoded = json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n"
                handle.write(encoded)
                digest.update(encoded.encode("utf-8"))
    manifest = {
        "generator": "pipeline-lab-v1",
        "format": "jsonlines",
        "partitions": written_partitions,
        "physical_records": len(records),
        "records_sha256": digest.hexdigest(),
    }
    manifest.update(metadata or {})
    (output / "_generation-manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def publish_kafka(
    records: List[Dict[str, Any]], brokers: str, topic: str, rate: float
) -> None:
    try:
        from confluent_kafka import Producer
    except ImportError as exc:  # pragma: no cover - exercised in the lab image
        raise SystemExit(
            "Kafka mode needs confluent-kafka. Run this command in the lab container."
        ) from exc

    producer = Producer(
        {
            "bootstrap.servers": brokers,
            "enable.idempotence": True,
            "acks": "all",
        }
    )
    delivery_errors: List[str] = []
    delivered = 0

    def on_delivery(error, _message):
        nonlocal delivered
        if error is not None:
            if len(delivery_errors) < 10:
                delivery_errors.append(str(error))
        else:
            delivered += 1

    interval = 0.0 if rate <= 0 else 1.0 / rate
    for record in records:
        while True:
            try:
                producer.produce(
                    topic,
                    key=record["event_id"].encode("utf-8"),
                    value=json.dumps(record, sort_keys=True).encode("utf-8"),
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if interval:
            time.sleep(interval)
    remaining = producer.flush(30)
    if remaining or delivery_errors or delivered != len(records):
        raise RuntimeError(
            "Kafka delivery incomplete: delivered={0}/{1}, queued={2}, errors={3}".format(
                delivered, len(records), remaining, delivery_errors
            )
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=2_000, help="logical event count")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--duplicate-rate", type=float, default=0.03)
    parser.add_argument("--invalid-rate", type=float, default=0.02)
    parser.add_argument("--late-rate", type=float, default=0.03)
    parser.add_argument("--output", type=Path, default=ROOT / "data/generated")
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--kafka-brokers")
    parser.add_argument("--topic", default="pipeline-events")
    parser.add_argument("--rate", type=float, default=0.0, help="Kafka events/second; 0=fast")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    for name in ("duplicate_rate", "invalid_rate", "late_rate"):
        value = getattr(args, name)
        if not 0 <= value <= 1:
            raise SystemExit("--{0} must be between 0 and 1".format(name.replace("_", "-")))
    if args.events <= 0 or args.partitions <= 0:
        raise SystemExit("--events and --partitions must be positive")
    if args.rate < 0:
        raise SystemExit("--rate must be non-negative")

    records = build_records(
        args.events,
        args.seed,
        args.duplicate_rate,
        args.invalid_rate,
        args.late_rate,
    )
    if args.kafka_brokers:
        publish_kafka(records, args.kafka_brokers, args.topic, args.rate)
        destination = "Kafka topic {0}".format(args.topic)
    else:
        write_jsonl(
            records,
            args.output,
            args.partitions,
            {
                "logical_events": args.events,
                "seed": args.seed,
                "duplicate_rate": args.duplicate_rate,
                "invalid_rate": args.invalid_rate,
                "late_rate": args.late_rate,
            },
        )
        destination = str(args.output)
    print(
        json.dumps(
            {
                "logical_events": args.events,
                "physical_records": len(records),
                "destination": destination,
                "seed": args.seed,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
