from datetime import datetime, timezone
import json

import pytest

from tools.verify_outputs import canonical_metrics, compare, timestamp_text, verify_ray


def test_canonicalizes_engine_timestamp_and_numbers():
    rows = [
        {
            "window_start": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "window_end": "2026-01-01T00:05:00Z",
            "region": "ap-east",
            "category": "books",
            "event_count": 2.0,
            "unique_users": 1,
            "gross_revenue_cents": 3000,
        }
    ]
    canonical = canonical_metrics(rows)[0]
    assert canonical["window_start"] == "2026-01-01T00:00:00.000Z"
    assert canonical["window_end"] == "2026-01-01T00:05:00.000Z"
    assert canonical["event_count"] == 2


def test_compare_reports_count_mismatch():
    failures = compare({"invalid_records": 2}, {"invalid_records": 3})
    assert failures == ["invalid_records: expected 2, got 3"]


def test_normalizes_timezone_offsets():
    assert timestamp_text("2026-01-01T08:00:00+08:00") == "2026-01-01T00:00:00.000Z"


def test_ray_requires_committed_output(tmp_path):
    with pytest.raises(ValueError, match="missing _SUCCESS"):
        verify_ray(tmp_path)


def test_ray_verifier_checks_real_files_not_only_manifest(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    for directory in ("scored", "metrics", "quarantine"):
        (tmp_path / directory).mkdir()
    metric = {
        "window_start": "2026-01-01T00:00:00.000Z",
        "window_end": "2026-01-01T00:05:00.000Z",
        "region": "ap-east",
        "category": "books",
        "event_count": 1,
        "unique_users": 1,
        "gross_revenue_cents": 1000,
    }
    pq.write_table(pa.Table.from_pylist([{"event_id": "e1", "risk_label": "normal"}]), tmp_path / "scored/part.parquet")
    pq.write_table(pa.Table.from_pylist([metric]), tmp_path / "metrics/part.parquet")
    manifest = {
        "invalid_records": 0,
        "scored_records": 1,
        "high_risk_records": 0,
        "metrics": [metric],
    }
    (tmp_path / "_SUCCESS").touch()
    (tmp_path / "run-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    assert verify_ray(tmp_path)["valid_records_after_dedup"] == 1
    # A dishonest/stale manifest must not make a corrupted result pass.
    pq.write_table(pa.Table.from_pylist([dict(metric, gross_revenue_cents=999)]), tmp_path / "metrics/part.parquet")
    with pytest.raises(ValueError, match="disagrees with stored data: metrics"):
        verify_ray(tmp_path)
