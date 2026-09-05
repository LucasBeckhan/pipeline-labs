"""Spark Declarative Pipelines (Spark 4.2+) version of the batch DAG."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

spark: SparkSession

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


@dp.temporary_view(name="raw_events")
def raw_events() -> DataFrame:
    return spark.read.schema(EVENT_SCHEMA).json("/workspace/data/generated")


@dp.materialized_view(name="valid_events")
def valid_events() -> DataFrame:
    checked = (
        spark.table("raw_events")
        .withColumn(
            "event_ts",
            F.try_to_timestamp("event_time", F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX")),
        )
        .withColumn(
            "ingest_ts",
            F.try_to_timestamp("ingest_time", F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX")),
        )
        .filter(F.col("schema_version") == 1)
        .filter(F.col("event_id").isNotNull() & (F.trim("event_id") != ""))
        .filter(F.col("user_id").isNotNull() & (F.trim("user_id") != ""))
        .filter(F.col("product_id").isNotNull() & (F.trim("product_id") != ""))
        .filter(F.col("event_type").isin("view", "cart", "purchase"))
        .filter(F.col("category").isin("books", "electronics", "fashion", "sports"))
        .filter(F.col("region").isin("ap-east", "ap-south", "eu-west", "us-east"))
        .filter(F.col("price_cents") >= 0)
        .filter(F.col("quantity") > 0)
        .filter(F.col("event_ts").isNotNull() & F.col("ingest_ts").isNotNull())
        .withColumn(
            "revenue_cents",
            F.when(
                F.col("event_type") == "purchase",
                F.col("price_cents") * F.col("quantity"),
            ).otherwise(F.lit(0)),
        )
    )
    latest = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").desc())
    return (
        checked.withColumn("_row_number", F.row_number().over(latest))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


@dp.materialized_view(name="five_minute_metrics")
def five_minute_metrics() -> DataFrame:
    return (
        spark.table("valid_events")
        .groupBy(F.window("event_ts", "5 minutes"), "region", "category")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.sum("revenue_cents").alias("gross_revenue_cents"),
        )
    )
