#!/usr/bin/env python3
"""Run the dependency-free reference pipeline and emit a verification manifest."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, Iterable, List

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.event_model import (  # noqa: E402
    deduplicate_latest,
    reference_metrics,
    risk_score,
    validate_event,
)


def read_records(input_path: Path) -> Iterable[Dict[str, Any]]:
    paths = sorted(input_path.glob("*.jsonl")) if input_path.is_dir() else [input_path]
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, start=1):
                if line.strip():
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError as exc:
                        raise ValueError("{0}:{1}: {2}".format(path, line_number, exc)) from exc


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/generated")
    parser.add_argument("--output", type=Path, default=ROOT / "output/reference/manifest.json")
    args = parser.parse_args()

    records = list(read_records(args.input))
    valid = [record for record in records if not validate_event(record)]
    invalid = [record for record in records if validate_event(record)]
    deduped = deduplicate_latest(valid)
    scored = [dict(event, risk_score=risk_score(event)) for event in deduped]
    manifest = {
        "physical_records": len(records),
        "valid_records_before_dedup": len(valid),
        "invalid_records": len(invalid),
        "valid_records_after_dedup": len(deduped),
        "high_risk_records": sum(item["risk_score"] >= 0.5 for item in scored),
        "metrics": reference_metrics(records),
    }
    generation_manifest = args.input / "_generation-manifest.json"
    if args.input.is_dir() and generation_manifest.exists():
        generated = json.loads(generation_manifest.read_text(encoding="utf-8"))
        manifest["source_records_sha256"] = generated.get("records_sha256")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    print(json.dumps({key: value for key, value in manifest.items() if key != "metrics"}))
    print("manifest={0}".format(args.output))


if __name__ == "__main__":
    main()
