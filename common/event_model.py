"""Canonical event contract and reference business rules used by every lab.

Keep this module dependency-free.  Spark, Flink, and Ray deliberately re-express
these rules in their native APIs, while the verifier uses this implementation as
an independent oracle.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from numbers import Integral
from typing import Any, Dict, Iterable, List, Mapping, Tuple


VALID_EVENT_TYPES = {"view", "cart", "purchase"}
VALID_CATEGORIES = {"books", "electronics", "fashion", "sports"}
VALID_REGIONS = {"ap-east", "ap-south", "eu-west", "us-east"}
REQUIRED_FIELDS = {
    "schema_version",
    "event_id",
    "user_id",
    "event_type",
    "product_id",
    "category",
    "price_cents",
    "quantity",
    "event_time",
    "ingest_time",
    "region",
}


def parse_utc(value: Any) -> datetime:
    """Parse an ISO-8601 value and normalize it to an aware UTC datetime."""

    if not isinstance(value, str) or not value.strip():
        raise ValueError("timestamp must be a non-empty ISO-8601 string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp must contain a timezone")
    return parsed.astimezone(timezone.utc)


def validate_event(event: Mapping[str, Any]) -> List[str]:
    """Return stable reason codes; an empty list means the event is valid."""

    errors: List[str] = []
    missing = sorted(REQUIRED_FIELDS.difference(event))
    if missing:
        errors.append("missing_fields:" + ",".join(missing))

    version = event.get("schema_version")
    if isinstance(version, bool) or not isinstance(version, Integral) or version != 1:
        errors.append("unsupported_schema_version")

    for field in ("event_id", "user_id", "product_id"):
        value = event.get(field)
        if not isinstance(value, str) or not value.strip():
            errors.append("invalid_" + field)

    for field, allowed in (
        ("event_type", VALID_EVENT_TYPES),
        ("category", VALID_CATEGORIES),
        ("region", VALID_REGIONS),
    ):
        value = event.get(field)
        if not isinstance(value, str) or value not in allowed:
            errors.append("invalid_" + field)

    price = event.get("price_cents")
    if isinstance(price, bool) or not isinstance(price, Integral) or price < 0:
        errors.append("invalid_price_cents")
    quantity = event.get("quantity")
    if isinstance(quantity, bool) or not isinstance(quantity, Integral) or quantity <= 0:
        errors.append("invalid_quantity")

    for field in ("event_time", "ingest_time"):
        try:
            parse_utc(event.get(field))
        except (TypeError, ValueError):
            errors.append("invalid_" + field)

    return errors


def revenue_cents(event: Mapping[str, Any]) -> int:
    """Revenue counts purchases only; integer cents avoid floating-point drift."""

    if event.get("event_type") != "purchase":
        return 0
    return int(event["price_cents"]) * int(event["quantity"])


def risk_score(event: Mapping[str, Any]) -> float:
    """Deterministic stand-in for an expensive Python/ML inference function."""

    amount_cents = revenue_cents(event)
    event_hour = parse_utc(event["event_time"]).hour
    score = 0.05
    score += 0.35 if amount_cents > 20_000 else 0.0
    score += 0.20 if int(event["quantity"]) >= 3 else 0.0
    score += 0.15 if event["region"] == "ap-south" else 0.0
    score += 0.15 if event_hour < 6 else 0.0
    return round(min(score, 0.99), 4)


def five_minute_window(timestamp: str) -> Tuple[str, str]:
    instant = parse_utc(timestamp)
    start = instant.replace(minute=(instant.minute // 5) * 5, second=0, microsecond=0)
    end = start + timedelta(minutes=5)
    return isoformat_z(start), isoformat_z(end)


def isoformat_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def deduplicate_latest(events: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Keep the record with greatest ingest_time for each event_id."""

    latest: Dict[str, Dict[str, Any]] = {}
    for raw in events:
        event = dict(raw)
        event_id = str(event["event_id"])
        previous = latest.get(event_id)
        if previous is None or parse_utc(event["ingest_time"]) > parse_utc(
            previous["ingest_time"]
        ):
            latest[event_id] = event
    return [latest[key] for key in sorted(latest)]


def reference_metrics(events: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Compute the canonical five-minute metrics after validation and dedup."""

    valid = [dict(event) for event in events if not validate_event(event)]
    deduped = deduplicate_latest(valid)
    groups: Dict[Tuple[str, str, str, str], Dict[str, Any]] = {}

    for event in deduped:
        window_start, window_end = five_minute_window(str(event["event_time"]))
        key = (window_start, window_end, str(event["region"]), str(event["category"]))
        group = groups.setdefault(
            key,
            {
                "window_start": window_start,
                "window_end": window_end,
                "region": event["region"],
                "category": event["category"],
                "event_count": 0,
                "users": set(),
                "gross_revenue_cents": 0,
            },
        )
        group["event_count"] += 1
        group["users"].add(event["user_id"])
        group["gross_revenue_cents"] += revenue_cents(event)

    result: List[Dict[str, Any]] = []
    for key in sorted(groups):
        group = groups[key]
        result.append(
            {
                "window_start": group["window_start"],
                "window_end": group["window_end"],
                "region": group["region"],
                "category": group["category"],
                "event_count": group["event_count"],
                "unique_users": len(group["users"]),
                "gross_revenue_cents": group["gross_revenue_cents"],
            }
        )
    return result
