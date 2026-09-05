"""Reusable Spark transformations shared by batch and streaming labs."""

from __future__ import annotations

from typing import Dict

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window


EVENT_SCHEMA = T.StructType(
    [
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("price_cents", T.LongType()),
        T.StructField("quantity", T.IntegerType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("ingest_time", T.StringType()),
        T.StructField("region", T.StringType()),
    ]
)


def _reason(condition: Column, code: str) -> Column:
    return F.when(condition, F.lit(code))


def parse_and_validate(raw_lines: DataFrame) -> DataFrame:
    """Parse raw JSON text and add typed timestamps plus an ``errors`` array."""

    source_columns = [
        name for name in ("topic", "partition", "offset", "kafka_ingest_ts")
        if name in raw_lines.columns
    ]
    parsed = raw_lines.select(
        F.col("value").alias("raw_json"),
        F.input_file_name().alias("source_file"),
        *[F.col(name) for name in source_columns],
        F.from_json(F.col("value"), EVENT_SCHEMA).alias("event"),
    ).select("raw_json", "source_file", *source_columns, "event.*")

    # Spark 4 enables ANSI mode by default. A malformed timestamp belongs in
    # quarantine, not in an exception that aborts the entire job.
    timestamp_pattern = F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX")
    typed = parsed.withColumn(
        "event_ts", F.try_to_timestamp("event_time", timestamp_pattern)
    ).withColumn(
        "ingest_ts", F.try_to_timestamp("ingest_time", timestamp_pattern)
    )

    candidates = F.array(
        _reason(F.col("event_id").isNull() | (F.trim("event_id") == ""), "invalid_event_id"),
        _reason(F.col("user_id").isNull() | (F.trim("user_id") == ""), "invalid_user_id"),
        _reason(
            F.col("product_id").isNull() | (F.trim("product_id") == ""),
            "invalid_product_id",
        ),
        _reason(
            F.col("schema_version").isNull() | (F.col("schema_version") != 1),
            "unsupported_schema_version",
        ),
        _reason(
            F.col("event_type").isNull()
            | ~F.col("event_type").isin("view", "cart", "purchase"),
            "invalid_event_type",
        ),
        _reason(
            F.col("category").isNull()
            | ~F.col("category").isin("books", "electronics", "fashion", "sports"),
            "invalid_category",
        ),
        _reason(
            F.col("region").isNull()
            | ~F.col("region").isin("ap-east", "ap-south", "eu-west", "us-east"),
            "invalid_region",
        ),
        _reason(
            F.col("price_cents").isNull() | (F.col("price_cents") < 0),
            "invalid_price_cents",
        ),
        _reason(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity"),
        _reason(F.col("event_ts").isNull(), "invalid_event_time"),
        _reason(F.col("ingest_ts").isNull(), "invalid_ingest_time"),
    )
    return typed.withColumn("errors", F.filter(candidates, lambda item: item.isNotNull()))


def enrich(valid: DataFrame) -> DataFrame:
    """Add deterministic business columns without Python UDF serialization."""

    return valid.withColumn(
        "revenue_cents",
        F.when(
            F.col("event_type") == "purchase",
            F.col("price_cents") * F.col("quantity"),
        ).otherwise(F.lit(0)),
    ).withColumn("event_date", F.to_date("event_ts"))


def build_batch_tables(raw_lines: DataFrame) -> Dict[str, DataFrame]:
    checked = parse_and_validate(raw_lines)
    quarantine = checked.filter(F.size("errors") > 0)
    valid = checked.filter(F.size("errors") == 0)

    latest = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").desc())
    silver = (
        enrich(valid)
        .withColumn("_row_number", F.row_number().over(latest))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "raw_json", "errors")
    )

    gold = (
        silver.groupBy(
            F.window("event_ts", "5 minutes").alias("event_window"),
            "region",
            "category",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.sum("revenue_cents").alias("gross_revenue_cents"),
        )
        .select(
            F.col("event_window.start").alias("window_start"),
            F.col("event_window.end").alias("window_end"),
            "region",
            "category",
            "event_count",
            "unique_users",
            "gross_revenue_cents",
        )
    )
    return {
        "bronze": checked,
        "quarantine": quarantine,
        "silver": silver,
        "gold": gold,
    }
