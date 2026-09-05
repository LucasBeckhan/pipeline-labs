"""Reference solutions for the Spark operator exercises in Lab 15."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from labs.spark.pipeline import parse_and_validate


def parse_valid_events(raw_lines: DataFrame) -> DataFrame:
    checked = parse_and_validate(raw_lines)
    return checked.filter(F.size("errors") == 0)


def latest_event_per_id(valid_events: DataFrame) -> DataFrame:
    latest = Window.partitionBy("event_id").orderBy(
        F.col("ingest_ts").desc(),
        F.col("event_ts").desc(),
        F.col("product_id").asc(),
    )
    return (
        valid_events.withColumn("_rank", F.row_number().over(latest))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def purchase_revenue(events: DataFrame) -> DataFrame:
    return (
        events.filter(F.col("event_type") == "purchase")
        .withColumn("revenue_cents", F.col("price_cents") * F.col("quantity"))
        .select("event_id", "user_id", "region", "category", "revenue_cents")
    )


def region_category_metrics(events: DataFrame) -> DataFrame:
    enriched = events.withColumn(
        "revenue_cents",
        F.when(
            F.col("event_type") == "purchase",
            F.col("price_cents") * F.col("quantity"),
        ).otherwise(F.lit(0)),
    )
    return enriched.groupBy("region", "category").agg(
        F.count("*").alias("event_count"),
        F.countDistinct("user_id").alias("unique_users"),
        F.sum("revenue_cents").alias("gross_revenue_cents"),
    )


def top_categories_per_region(metrics: DataFrame, limit: int) -> DataFrame:
    if limit <= 0:
        raise ValueError("limit must be positive")
    ranking = Window.partitionBy("region").orderBy(
        F.col("gross_revenue_cents").desc(), F.col("category").asc()
    )
    return (
        metrics.withColumn("rank", F.row_number().over(ranking))
        .filter(F.col("rank") <= limit)
    )


def join_latest_product_dimension(
    events: DataFrame, products: DataFrame
) -> DataFrame:
    latest = Window.partitionBy("product_id").orderBy(
        F.col("updated_at").desc(), F.col("brand").asc()
    )
    dimension = (
        products.withColumn("_rank", F.row_number().over(latest))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )
    return events.join(F.broadcast(dimension), ["product_id"], "left")
