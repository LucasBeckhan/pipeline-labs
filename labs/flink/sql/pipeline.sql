-- Flink SQL companion to the DataStream lab.
--
-- Run with Flink SQL Client (the Make target supplies the lab's shaded JAR).
-- This bounded SQL path demonstrates full-data latest-ingest deduplication.
-- The Java DataStream job is the Kafka streaming exercise, including raw
-- malformed JSON quarantine and a too-late side output.

SET 'execution.runtime-mode' = 'batch';
SET 'pipeline.name' = 'pipeline-lab-flink-sql';
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE source_events (
    schema_version INT,
    event_id STRING,
    user_id STRING,
    event_type STRING,
    product_id STRING,
    category STRING,
    price_cents BIGINT,
    quantity INT,
    event_time TIMESTAMP_LTZ(3),
    ingest_time TIMESTAMP_LTZ(3),
    region STRING,
    WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///workspace/data/generated',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true'
);

CREATE TEMPORARY VIEW checked_events AS
SELECT *,
    CONCAT_WS(',',
        CASE WHEN schema_version IS NULL OR schema_version <> 1
            THEN 'unsupported_schema_version' END,
        CASE WHEN event_id IS NULL OR CHAR_LENGTH(TRIM(event_id)) = 0
            THEN 'invalid_event_id' END,
        CASE WHEN user_id IS NULL OR CHAR_LENGTH(TRIM(user_id)) = 0
            THEN 'invalid_user_id' END,
        CASE WHEN product_id IS NULL OR CHAR_LENGTH(TRIM(product_id)) = 0
            THEN 'invalid_product_id' END,
        CASE WHEN event_type IS NULL
                  OR event_type NOT IN ('view', 'cart', 'purchase')
            THEN 'invalid_event_type' END,
        CASE WHEN category IS NULL
                  OR category NOT IN ('books', 'electronics', 'fashion', 'sports')
            THEN 'invalid_category' END,
        CASE WHEN region IS NULL
                  OR region NOT IN ('ap-east', 'ap-south', 'eu-west', 'us-east')
            THEN 'invalid_region' END,
        CASE WHEN price_cents IS NULL OR price_cents < 0
            THEN 'invalid_price_cents' END,
        CASE WHEN quantity IS NULL OR quantity <= 0
            THEN 'invalid_quantity' END,
        CASE WHEN event_time IS NULL THEN 'invalid_event_time' END,
        CASE WHEN ingest_time IS NULL THEN 'invalid_ingest_time' END
    ) AS error_reasons
FROM source_events;

CREATE TEMPORARY VIEW valid_events AS
SELECT *
FROM checked_events
WHERE error_reasons = '';

-- Bounded input makes "latest ingest_time" well defined and produces a final
-- append-only result. Simply switching this script to streaming is not enough:
-- general ROW_NUMBER changes can require a changelog-capable downstream plan.
CREATE TEMPORARY VIEW deduplicated_events AS
SELECT
    schema_version, event_id, user_id, event_type, product_id, category,
    price_cents, quantity, event_time, ingest_time, region
FROM (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY ingest_time DESC
        ) AS row_num
    FROM valid_events
)
WHERE row_num = 1;

CREATE TABLE metric_output (
    window_start TIMESTAMP_LTZ(3),
    window_end TIMESTAMP_LTZ(3),
    region STRING,
    category STRING,
    event_count BIGINT,
    unique_users BIGINT,
    gross_revenue_cents BIGINT
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///workspace/output/flink-sql/metrics',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TABLE quarantine_output (
    event_id STRING,
    error_reasons STRING
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///workspace/output/flink-sql/quarantine',
    'format' = 'json'
);

EXECUTE STATEMENT SET
BEGIN
    INSERT INTO metric_output
    SELECT
        window_start,
        window_end,
        region,
        category,
        COUNT(*) AS event_count,
        COUNT(DISTINCT user_id) AS unique_users,
        SUM(
            CASE WHEN event_type = 'purchase'
                THEN price_cents * CAST(quantity AS BIGINT)
                ELSE CAST(0 AS BIGINT)
            END
        ) AS gross_revenue_cents
    FROM TABLE(
        TUMBLE(
            TABLE deduplicated_events,
            DESCRIPTOR(event_time),
            INTERVAL '5' MINUTE
        )
    )
    GROUP BY window_start, window_end, region, category;

    INSERT INTO quarantine_output
    SELECT event_id, error_reasons
    FROM checked_events
    WHERE error_reasons <> '';
END;
