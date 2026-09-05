from datetime import datetime, timezone
import json

import pytest

from common.event_model import (
    deduplicate_latest,
    five_minute_window,
    isoformat_z,
    parse_utc,
    reference_metrics,
    risk_score,
    validate_event,
)
from tools.generate_events import build_records, write_jsonl


def valid_event():
    return {
        "schema_version": 1,
        "event_id": "evt-1",
        "user_id": "user-1",
        "event_type": "purchase",
        "product_id": "product-1",
        "category": "books",
        "price_cents": 12_000,
        "quantity": 2,
        "event_time": "2026-01-01T00:03:20.000Z",
        "ingest_time": "2026-01-01T00:04:00.000Z",
        "region": "ap-south",
    }


def test_validation_and_window():
    event = valid_event()
    assert validate_event(event) == []
    assert five_minute_window(event["event_time"]) == (
        "2026-01-01T00:00:00.000Z",
        "2026-01-01T00:05:00.000Z",
    )
    event["quantity"] = 0
    assert "invalid_quantity" in validate_event(event)


def test_latest_duplicate_wins():
    older = valid_event()
    newer = dict(older, ingest_time="2026-01-01T00:05:00.000Z", price_cents=15_000)
    assert deduplicate_latest([older, newer])[0]["price_cents"] == 15_000


def test_reference_metrics_and_score():
    event = valid_event()
    metrics = reference_metrics([event, dict(event)])
    assert metrics[0]["event_count"] == 1
    assert metrics[0]["gross_revenue_cents"] == 24_000
    assert risk_score(event) >= 0.5


def test_generator_is_deterministic():
    left = build_records(50, 7, 0.05, 0.05, 0.05)
    right = build_records(50, 7, 0.05, 0.05, 0.05)
    assert left == right
    assert all(parse_utc(event["event_time"]) <= parse_utc(event["ingest_time"]) for event in left)
    assert isoformat_z(datetime(2026, 1, 1, tzinfo=timezone.utc)).endswith("Z")


@pytest.mark.parametrize("field", ["event_type", "category", "region"])
def test_malformed_enum_is_quarantined_not_crashed(field):
    assert "invalid_" + field in validate_event(dict(valid_event(), **{field: ["bad"]}))
    event = valid_event()
    event.pop(field)
    assert "invalid_" + field in validate_event(event)


def test_boolean_is_not_an_integer_business_value():
    event = dict(valid_event(), schema_version=True, price_cents=True, quantity=True)
    assert set(validate_event(event)) == {
        "unsupported_schema_version", "invalid_price_cents", "invalid_quantity"
    }


def test_generator_refuses_unrelated_output_and_preserves_it(tmp_path):
    unrelated = tmp_path / "keep.txt"
    unrelated.write_text("my data", encoding="utf-8")
    with pytest.raises(ValueError, match="generator-managed"):
        write_jsonl([valid_event()], tmp_path, 1)
    assert unrelated.read_text(encoding="utf-8") == "my data"


def test_generator_can_replace_its_own_output(tmp_path):
    output = tmp_path / "generated"
    write_jsonl([valid_event(), valid_event()], output, 2)
    write_jsonl([valid_event()], output, 1)
    assert len(list(output.glob("events-*.jsonl"))) == 1
    manifest = json.loads((output / "_generation-manifest.json").read_text())
    assert manifest["physical_records"] == 1
