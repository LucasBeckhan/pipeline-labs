#!/usr/bin/env python3
"""Ray Core fan-out/fan-in DAG with ObjectRef, actor, placement, and retry."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Dict, Iterable, List

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from common.event_model import (  # noqa: E402
    deduplicate_latest,
    reference_metrics,
    risk_score,
    validate_event,
)


@ray.remote
class AuditActor:
    def __init__(self):
        self.files: Dict[str, Dict] = {}

    def record(self, path: str, physical: int, invalid: int, node_id: str) -> None:
        self.files[path] = {
            "physical": physical,
            "invalid": invalid,
            "node_id": node_id,
        }

    def snapshot(self) -> Dict[str, Dict]:
        return dict(self.files)


@ray.remote(max_retries=2, retry_exceptions=True)
def load_partition(
    path: str,
    shared_rules: Dict,
    audit,
    failure_marker: str,
    inject_failure: bool,
) -> Dict:
    del shared_rules  # Auto-dereferenced ObjectRef demonstrates shared immutable input.
    marker = Path(failure_marker)
    if inject_failure and not marker.exists():
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text("fail exactly once\n", encoding="utf-8")
        raise RuntimeError("intentional first-attempt failure")

    records: List[Dict] = []
    with Path(path).open(encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                records.append(json.loads(line))
    invalid = [record for record in records if validate_event(record)]
    node_id = ray.get_runtime_context().get_node_id()
    ray.get(audit.record.remote(path, len(records), len(invalid), node_id))
    return {"records": records, "node_id": node_id}


def alive_compute_nodes() -> List[str]:
    nodes = []
    for node in ray.nodes():
        if node["Alive"] and node.get("Resources", {}).get("CPU", 0) > 0:
            nodes.append(node["NodeID"])
    return sorted(nodes)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("/workspace/data/generated"))
    parser.add_argument("--output", type=Path, default=Path("/workspace/output/ray/core.json"))
    parser.add_argument("--address", default=os.environ.get("RAY_ADDRESS"))
    parser.add_argument("--inject-failure", action="store_true")
    args = parser.parse_args()

    ray.init(address=args.address or None)
    try:
        paths = sorted(args.input.glob("*.jsonl"))
        if not paths:
            raise FileNotFoundError("no .jsonl input under {0}".format(args.input))
        node_ids = alive_compute_nodes()
        shared_rules = ray.put({"schema_version": 1, "currency": "cents"})
        audit = AuditActor.remote()
        marker = str(args.output.parent / ".core-failure-once")

        futures = []
        for index, path in enumerate(paths):
            options = {}
            if node_ids:
                options["scheduling_strategy"] = NodeAffinitySchedulingStrategy(
                    node_id=node_ids[index % len(node_ids)], soft=False
                )
            futures.append(
                load_partition.options(**options).remote(
                    str(path),
                    shared_rules,
                    audit,
                    marker,
                    args.inject_failure and index == 0,
                )
            )

        # One batched ray.get allows all partitions to run concurrently.
        partitions = ray.get(futures)
        records = [record for part in partitions for record in part["records"]]
        valid = [record for record in records if not validate_event(record)]
        deduped = deduplicate_latest(valid)
        result = {
            "physical_records": len(records),
            "valid_records_after_dedup": len(deduped),
            "high_risk_records": sum(risk_score(event) >= 0.5 for event in deduped),
            "worker_node_ids": sorted({part["node_id"] for part in partitions}),
            "audit": ray.get(audit.snapshot.remote()),
            "metrics": reference_metrics(records),
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        print(json.dumps({key: value for key, value in result.items() if key != "metrics"}))
        print("output={0}".format(args.output))
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
