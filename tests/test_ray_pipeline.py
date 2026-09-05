import pytest
import json

ray = pytest.importorskip("ray")

from labs.ray.data_pipeline import build_pipeline, read_events


def test_ray_data_pipeline_semantics(tmp_path):
    ray.init(num_cpus=2, include_dashboard=False)
    try:
        good = {
            "schema_version": 1,
            "event_id": "e1",
            "user_id": "u1",
            "event_type": "purchase",
            "product_id": "p1",
            "category": "books",
            "price_cents": 1200,
            "quantity": 2,
            "event_time": "2026-01-01T00:01:00.000Z",
            "ingest_time": "2026-01-01T00:02:00.000Z",
            "region": "ap-east",
        }
        newer = dict(good, ingest_time="2026-01-01T00:03:00.000Z", price_cents=1500)
        bad = dict(good, event_id="bad", quantity=0)
        # Exercise the real file reader as well as the transforms: a from_items
        # fixture alone misses readers that turn *_time strings into Timestamp.
        (tmp_path / "events.jsonl").write_text(
            "\n".join(json.dumps(event) for event in [good, newer, bad]) + "\n",
            encoding="utf-8",
        )
        dataset = read_events(str(tmp_path))
        assert isinstance(dataset.take(1)[0]["event_time"], str)
        invalid, scored, metrics = build_pipeline(dataset, scorer_actors=1, batch_size=2)
        assert invalid.count() == 1
        assert scored.count() == 1
        metric = metrics.take_all()[0]
        assert metric["event_count"] == 1
        assert metric["gross_revenue_cents"] == 3000
    finally:
        ray.shutdown()
