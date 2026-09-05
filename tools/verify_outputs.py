#!/usr/bin/env python3
"""Compare an engine's deterministic batch output with the Python oracle."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List


METRIC_FIELDS = (
    "window_start",
    "window_end",
    "region",
    "category",
    "event_count",
    "unique_users",
    "gross_revenue_cents",
)


def timestamp_text(value: Any) -> str:
    instant = value if isinstance(value, datetime) else datetime.fromisoformat(
        str(value).replace("Z", "+00:00")
    )
    if instant.tzinfo is None:
        # Spark is configured with session.timeZone=UTC throughout these labs.
        instant = instant.replace(tzinfo=timezone.utc)
    return instant.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def canonical_metrics(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    result = []
    for row in rows:
        item = {field: row[field] for field in METRIC_FIELDS}
        item["window_start"] = timestamp_text(item["window_start"])
        item["window_end"] = timestamp_text(item["window_end"])
        for field in ("event_count", "unique_users", "gross_revenue_cents"):
            original = item[field]
            item[field] = int(original)
            if isinstance(original, bool) or item[field] != original or item[field] < 0:
                raise ValueError("{0} must be a non-negative integer, got {1!r}".format(field, original))
        result.append(item)
    return sorted(
        result,
        key=lambda row: (
            row["window_start"],
            row["window_end"],
            row["region"],
            row["category"],
        ),
    )


def load_parquet(path: Path) -> List[Dict[str, Any]]:
    try:
        import pyarrow.dataset as ds
    except ImportError as exc:
        raise SystemExit("Parquet verification needs pyarrow; run inside the toolbox image") from exc
    if not path.is_dir():
        raise FileNotFoundError("Missing Parquet output directory: {0}".format(path))
    if not any(path.rglob("*.parquet")):
        return []
    return ds.dataset(str(path), format="parquet", partitioning="hive").to_table().to_pylist()


def verify_spark(root: Path) -> Dict[str, Any]:
    bronze = load_parquet(root / "bronze")
    quarantine = load_parquet(root / "quarantine")
    silver = load_parquet(root / "silver")
    gold = load_parquet(root / "gold")
    return {
        "physical_records": len(bronze),
        "valid_records_before_dedup": len(bronze) - len(quarantine),
        "invalid_records": len(quarantine),
        "valid_records_after_dedup": len(silver),
        "metrics": canonical_metrics(gold),
    }


def verify_ray(root: Path) -> Dict[str, Any]:
    if not (root / "_SUCCESS").is_file():
        raise ValueError("Ray output is not committed: missing _SUCCESS")
    manifest = json.loads((root / "run-manifest.json").read_text(encoding="utf-8"))
    scored = load_parquet(root / "scored")
    metrics = canonical_metrics(load_parquet(root / "metrics"))
    quarantine = read_json_parts(root / "quarantine")
    actual_counts = {
        "invalid_records": len(quarantine),
        "scored_records": len(scored),
        "high_risk_records": sum(row["risk_label"] == "high" for row in scored),
    }
    for key, value in actual_counts.items():
        if value != int(manifest[key]):
            raise ValueError("Ray manifest disagrees with stored data: {0}".format(key))
    if metrics != canonical_metrics(manifest["metrics"]):
        raise ValueError("Ray manifest disagrees with stored data: metrics")
    if len({row["event_id"] for row in scored}) != len(scored):
        raise ValueError("Ray scored output still contains duplicate event_id values")
    return {
        "invalid_records": actual_counts["invalid_records"],
        "valid_records_after_dedup": actual_counts["scored_records"],
        "high_risk_records": actual_counts["high_risk_records"],
        "metrics": metrics,
    }


def read_json_parts(path: Path) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for file_path in sorted(path.rglob("*")):
        if file_path.is_file() and not file_path.name.startswith((".", "_")):
            with file_path.open(encoding="utf-8") as handle:
                for line in handle:
                    if line.strip():
                        rows.append(json.loads(line))
    return rows


def verify_flink(root: Path) -> Dict[str, Any]:
    metrics = read_json_parts(root / "metrics")
    quarantine = read_json_parts(root / "quarantine")
    silver_path = root / "silver"
    result = {
        "invalid_records": len(quarantine),
        "valid_records_after_dedup": sum(row["event_count"] for row in metrics),
        "metrics": canonical_metrics(metrics),
    }
    if silver_path.exists():
        result["valid_records_after_dedup"] = len(read_json_parts(silver_path))
    return result


def compare(expected: Dict[str, Any], actual: Dict[str, Any]) -> List[str]:
    failures = []
    for key, value in actual.items():
        if key not in expected:
            continue
        expected_value = (
            canonical_metrics(expected[key]) if key == "metrics" else expected[key]
        )
        if value != expected_value:
            if key == "metrics":
                first_difference = next(
                    ((left, right) for left, right in zip(expected_value, value) if left != right),
                    None,
                )
                failures.append(
                    "metrics differ: expected {0} groups, got {1}; first differing pair={2}".format(
                        len(expected_value), len(value), first_difference
                    )
                )
            else:
                failures.append(
                    "{0}: expected {1!r}, got {2!r}".format(key, expected_value, value)
                )
    return failures


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=("spark", "flink", "ray"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--reference",
        type=Path,
        default=Path("/workspace/output/reference/manifest.json"),
    )
    args = parser.parse_args()

    expected = json.loads(args.reference.read_text(encoding="utf-8"))
    loader = {"spark": verify_spark, "flink": verify_flink, "ray": verify_ray}[
        args.engine
    ]
    try:
        actual = loader(args.output)
    except (ValueError, FileNotFoundError, KeyError) as exc:
        print(json.dumps({"status": "FAILED", "failures": [str(exc)]}, ensure_ascii=False))
        raise SystemExit(1) from exc
    failures = compare(expected, actual)
    if failures:
        print(json.dumps({"status": "FAILED", "failures": failures}, ensure_ascii=False, indent=2))
        raise SystemExit(1)
    print(
        json.dumps(
            {"status": "PASSED", "engine": args.engine, "checked": sorted(actual)},
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
