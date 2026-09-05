"""Isolated checks for Lab 15 Spark exercises.

The file name intentionally does not start with ``test_`` so the normal course
test suite stays green while the exercise file still contains TODOs.
"""

from __future__ import annotations

import importlib
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from labs.spark.pipeline import parse_and_validate


ROOT = Path(__file__).resolve().parents[3]
IMPLEMENTATION = os.environ.get(
    "OPERATOR_IMPL", "labs.spark.exercises.operator_exercises"
)
operators = importlib.import_module(IMPLEMENTATION)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("spark-operator-exercise-checks")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture()
def raw(spark):
    return spark.read.text(
        str(ROOT / "labs/15-operator-drills/data/events.jsonl")
    )


@pytest.fixture()
def valid(raw):
    return parse_and_validate(raw).filter(F.size("errors") == 0)


@pytest.fixture()
def latest(valid):
    ordering = Window.partitionBy("event_id").orderBy(
        F.col("ingest_ts").desc(),
        F.col("event_ts").desc(),
        F.col("product_id").asc(),
    )
    return (
        valid.withColumn("_rank", F.row_number().over(ordering))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def test_01_parse_valid_events(raw):
    result = operators.parse_valid_events(raw)
    assert result.count() == 7
    assert result.filter(F.size("errors") != 0).count() == 0


def test_02_latest_event_per_id(valid):
    result = operators.latest_event_per_id(valid)
    assert result.count() == 6
    assert result.select("event_id").distinct().count() == 6
    e1 = result.filter(F.col("event_id") == "e1").first()
    assert e1.price_cents == 1_200
    assert e1.ingest_ts == datetime(2026, 1, 1, 0, 3)


def test_03_purchase_revenue(latest):
    result = operators.purchase_revenue(latest)
    assert set(result.columns) == {
        "event_id", "user_id", "region", "category", "revenue_cents"
    }
    assert result.count() == 4
    assert result.agg(F.sum("revenue_cents")).first()[0] == 6_400


def test_04_region_category_metrics(latest):
    result = operators.region_category_metrics(latest)
    assert result.count() == 5
    totals = result.agg(
        F.sum("event_count"), F.sum("gross_revenue_cents")
    ).first()
    assert tuple(totals) == (6, 6_400)
    books = result.filter(
        (F.col("region") == "ap-east") & (F.col("category") == "books")
    ).first()
    assert (books.event_count, books.unique_users, books.gross_revenue_cents) == (
        2, 2, 2_400
    )


def test_05_top_categories_per_region(spark):
    metrics = spark.createDataFrame(
        [
            ("ap-east", "books", 2_400),
            ("ap-east", "sports", 500),
            ("ap-east", "electronics", 2_000),
            ("eu-west", "sports", 1_500),
            ("us-east", "fashion", 0),
        ],
        ["region", "category", "gross_revenue_cents"],
    )
    result = operators.top_categories_per_region(metrics, 1)
    rows = {(row.region, row.category, row.rank) for row in result.collect()}
    assert rows == {
        ("ap-east", "books", 1),
        ("eu-west", "sports", 1),
        ("us-east", "fashion", 1),
    }


def test_06_join_latest_product_dimension(spark, latest):
    products = spark.createDataFrame(
        [
            ("p1", "brand-old", datetime(2026, 1, 1, tzinfo=timezone.utc)),
            ("p1", "brand-new", datetime(2026, 1, 2, tzinfo=timezone.utc)),
            ("p2", "brand-two", datetime(2026, 1, 1, tzinfo=timezone.utc)),
        ],
        ["product_id", "brand", "updated_at"],
    )
    result = operators.join_latest_product_dimension(latest, products)
    assert result.count() == latest.count()
    assert result.filter(F.col("event_id") == "e1").first().brand == "brand-new"
    assert result.filter(F.col("event_id") == "e3").first().brand is None
