#!/usr/bin/env python3
"""Ray Data ETL + stateful actor-pool inference + grouped aggregation."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Dict, Tuple
from uuid import uuid4

import numpy as np
import pandas as pd
import ray
from ray.data import ActorPoolStrategy
from ray.data.aggregate import Count, CountDistinct, Sum

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from common.event_model import validate_event  # noqa: E402


def parse_json_line(row: Dict) -> Dict:
    """Keep ISO timestamps as strings instead of relying on date inference."""

    event = json.loads(row["text"])
    if not isinstance(event, dict):
        raise ValueError("Each JSONL record must be an object")
    return event


def read_events(input_path: str):
    # Ray 2.58's read_json(lines=True) uses pandas, which auto-converts *_time
    # columns. Arrow JSON also infers some date strings as timestamps. Reading
    # text and parsing JSON explicitly preserves the common wire contract.
    # This fixture injects invalid business values, not malformed JSON syntax;
    # syntactically broken JSON intentionally fails here instead of vanishing.
    return ray.data.read_text(input_path, file_extensions=["jsonl"]).map(parse_json_line)


def attach_validation(row: Dict) -> Dict:
    result = dict(row)
    result["validation_errors"] = validate_event(result)
    return result


def keep_latest(group: pd.DataFrame) -> pd.DataFrame:
    """One group is one event_id; this is safe only while each key stays small."""

    ordered = group.assign(_ingest_order=pd.to_datetime(group["ingest_time"], utc=True, format="ISO8601"))
    return ordered.sort_values("_ingest_order", kind="stable").tail(1).drop(columns="_ingest_order").copy()


def enrich_batch(batch: pd.DataFrame) -> pd.DataFrame:
    result = batch.copy()
    event_ts = pd.to_datetime(result["event_time"], utc=True, format="ISO8601")
    window_start = event_ts.dt.floor("5min")
    result["window_start"] = window_start.dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    result["window_end"] = (window_start + pd.Timedelta(minutes=5)).dt.strftime(
        "%Y-%m-%dT%H:%M:%S.000Z"
    )
    result["revenue_cents"] = np.where(
        result["event_type"].eq("purchase"),
        result["price_cents"].astype("int64") * result["quantity"].astype("int64"),
        0,
    ).astype("int64")
    return result


class BatchRiskScorer:
    """A callable class becomes a long-lived Ray actor (model loaded once)."""

    def __init__(self, model_load_ms: int = 25):
        time.sleep(model_load_ms / 1000.0)
        self.batches_seen = 0

    def __call__(self, batch: pd.DataFrame) -> pd.DataFrame:
        result = batch.copy()
        self.batches_seen += 1
        event_hour = pd.to_datetime(result["event_time"], utc=True, format="ISO8601").dt.hour
        score = np.full(len(result), 0.05, dtype="float64")
        score += np.where(result["revenue_cents"] > 20_000, 0.35, 0.0)
        score += np.where(result["quantity"] >= 3, 0.20, 0.0)
        score += np.where(result["region"].eq("ap-south"), 0.15, 0.0)
        score += np.where(event_hour < 6, 0.15, 0.0)
        result["risk_score"] = np.minimum(score, 0.99).round(4)
        result["risk_label"] = np.where(result["risk_score"] >= 0.5, "high", "normal")
        result["scorer_local_batch"] = self.batches_seen
        return result


def build_pipeline(dataset, scorer_actors: int = 2, batch_size: int = 512) -> Tuple:
    """Return invalid, scored, and metrics datasets without writing them."""

    if scorer_actors <= 0 or batch_size <= 0:
        raise ValueError("scorer_actors and batch_size must be positive")
    # Fixed actors hold their CPUs for their lifetime. Reserve one CPU for
    # upstream read/transform tasks so a larger pool cannot deadlock the DAG.
    # A freshly started Docker worker can need a few seconds to register.
    deadline = time.monotonic() + 30
    required_cpus = scorer_actors + 1
    while ray.cluster_resources().get("CPU", 0) < required_cpus:
        if time.monotonic() >= deadline:
            raise ValueError(
                "Need at least {0} cluster CPUs for {1} actors plus upstream work; "
                "reduce --scorer-actors or add workers".format(required_cpus, scorer_actors)
            )
        time.sleep(0.5)
    checked = dataset.map(attach_validation).materialize()
    invalid = checked.filter(lambda row: len(row["validation_errors"]) > 0)
    valid = checked.filter(lambda row: len(row["validation_errors"]) == 0).drop_columns(
        ["validation_errors"]
    )
    deduped = valid.groupby("event_id").map_groups(
        keep_latest,
        batch_format="pandas",
        zero_copy_batch=False,
    )
    enriched = deduped.map_batches(
        enrich_batch,
        batch_format="pandas",
        batch_size=batch_size,
        zero_copy_batch=False,
    )
    scored = enriched.map_batches(
        BatchRiskScorer,
        batch_format="pandas",
        batch_size=batch_size,
        compute=ActorPoolStrategy(size=scorer_actors),
        num_cpus=1,
        fn_constructor_kwargs={"model_load_ms": 25},
        zero_copy_batch=False,
    ).materialize()
    metrics = scored.groupby(
        ["window_start", "window_end", "region", "category"]
    ).aggregate(
        Count(alias_name="event_count"),
        CountDistinct("user_id", alias_name="unique_users"),
        Sum("revenue_cents", alias_name="gross_revenue_cents"),
    )
    return invalid, scored, metrics


def commit_outputs(invalid, scored, metrics, output_root: Path, run_id: str) -> Path:
    """Publish by directory rename so readers never see a half-written run."""

    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", run_id):
        raise ValueError("run_id must be a single safe name (letters, digits, '.', '_', '-')")
    final = output_root / run_id
    if final.exists():
        raise FileExistsError(
            "output already exists: {0}; choose a new --run-id or remove it explicitly".format(
                final
            )
        )
    # Preserve failed staging directories for diagnosis; never recursively
    # delete a user-supplied output path. A new attempt gets a unique directory.
    staging = output_root / (".staging-{0}-{1}".format(run_id, uuid4().hex))
    staging.mkdir(parents=True, exist_ok=False)

    invalid.write_json(str(staging / "quarantine"))
    scored.write_parquet(str(staging / "scored"))
    metrics.write_parquet(str(staging / "metrics"))

    metric_rows = sorted(
        metrics.take_all(),
        key=lambda row: (
            row["window_start"],
            row["window_end"],
            row["region"],
            row["category"],
        ),
    )
    manifest = {
        "engine": "ray",
        "ray_version": ray.__version__,
        "run_id": run_id,
        "invalid_records": invalid.count(),
        "scored_records": scored.count(),
        "high_risk_records": scored.filter(
            lambda row: row["risk_label"] == "high"
        ).count(),
        "metrics": metric_rows,
    }
    (staging / "run-manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    (staging / "_SUCCESS").write_text("\n", encoding="utf-8")
    output_root.mkdir(parents=True, exist_ok=True)
    staging.rename(final)
    return final


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="/workspace/data/generated")
    parser.add_argument("--output-root", type=Path, default=Path("/workspace/output/ray"))
    parser.add_argument("--run-id", default="ray-data-demo")
    parser.add_argument("--address", default=os.environ.get("RAY_ADDRESS"))
    parser.add_argument("--scorer-actors", type=int, default=2)
    parser.add_argument("--batch-size", type=int, default=512)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ray.init(address=args.address or None)
    try:
        dataset = read_events(args.input)
        invalid, scored, metrics = build_pipeline(
            dataset, args.scorer_actors, args.batch_size
        )
        scored = scored.materialize()
        metrics = metrics.materialize()
        print(scored.stats())
        destination = commit_outputs(invalid, scored, metrics, args.output_root, args.run_id)
        print("committed_output={0}".format(destination))
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
