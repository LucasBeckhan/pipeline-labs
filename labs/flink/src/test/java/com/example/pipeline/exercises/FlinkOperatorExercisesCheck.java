package com.example.pipeline.exercises;

import com.example.pipeline.Event;
import com.example.pipeline.WindowMetric;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Explicit Lab 15 checks. The class name ends in Check so ordinary Maven tests
 * do not run incomplete TODO exercises.
 */
class FlinkOperatorExercisesCheck {
    private FlinkOperators operators() {
        return Boolean.getBoolean("operator.solution")
                ? new FlinkOperatorSolutions()
                : new FlinkOperatorExercises();
    }

    private StreamExecutionEnvironment environment(RuntimeExecutionMode mode) {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(mode);
        env.setParallelism(1);
        return env;
    }

    @Test
    void exercise01ParsesOnlyValidRawJson() throws Exception {
        StreamExecutionEnvironment env = environment(RuntimeExecutionMode.BATCH);
        List<Event> result = operators().parseValid(env.fromData(
                        json("e1", "purchase", 1_000, 2),
                        "{not-json",
                        json("e2", "view", 500, 1)))
                .executeAndCollect(10);
        assertEquals(List.of("e1", "e2"), result.stream()
                .map(event -> event.eventId)
                .sorted()
                .toList());
    }

    @Test
    void exercise02FiltersPurchases() throws Exception {
        StreamExecutionEnvironment env = environment(RuntimeExecutionMode.BATCH);
        List<Event> result = operators().purchases(env.fromData(
                        event("e1", "u1", "purchase", "ap-east", "books", 1_000, 2, 1_000),
                        event("e2", "u2", "view", "ap-east", "books", 500, 1, 2_000),
                        event("e3", "u3", "cart", "eu-west", "sports", 500, 1, 3_000)))
                .executeAndCollect(10);
        assertEquals(List.of("e1"), result.stream().map(event -> event.eventId).toList());
    }

    @Test
    void exercise03MapsKeysAndReducesRevenue() throws Exception {
        StreamExecutionEnvironment env = environment(RuntimeExecutionMode.STREAMING);
        List<Tuple2<String, Long>> updates = operators()
                .runningRevenueByRegion(env.fromData(
                        event("e1", "u1", "purchase", "ap-east", "books", 1_000, 2, 1_000),
                        event("e2", "u2", "purchase", "ap-east", "sports", 500, 3, 2_000),
                        event("e3", "u3", "purchase", "eu-west", "sports", 700, 1, 3_000)))
                .executeAndCollect(20);
        long eastMaximum = updates.stream()
                .filter(value -> "ap-east".equals(value.f0))
                .mapToLong(value -> value.f1)
                .max()
                .orElseThrow();
        assertEquals(3_500L, eastMaximum);
    }

    @Test
    void exercise04UsesKeyedStateForFirstSeenDedup() throws Exception {
        StreamExecutionEnvironment env = environment(RuntimeExecutionMode.STREAMING);
        List<Event> result = operators().firstSeenByEventId(env.fromData(
                        event("e1", "u1", "purchase", "ap-east", "books", 1_000, 2, 1_000),
                        event("e1", "u1", "purchase", "ap-east", "books", 1_200, 2, 2_000),
                        event("e2", "u2", "view", "ap-east", "books", 500, 1, 3_000)))
                .executeAndCollect(10);
        assertEquals(2, result.size());
        Event e1 = result.stream()
                .filter(event -> "e1".equals(event.eventId))
                .findFirst()
                .orElseThrow();
        assertEquals(1_000L, e1.priceCents);
    }

    @Test
    void exercise05BuildsEventTimeWindowAggregate() throws Exception {
        StreamExecutionEnvironment env = environment(RuntimeExecutionMode.STREAMING);
        List<WindowMetric> result = operators().fiveMinuteMetrics(env.fromData(
                        event("e1", "u1", "view", "ap-east", "books", 1_000, 1, 60_000),
                        event("e2", "u1", "purchase", "ap-east", "books", 1_250, 2, 120_000),
                        event("e3", "u2", "purchase", "ap-east", "books", 500, 3, 180_000)))
                .executeAndCollect(10);
        assertEquals(1, result.size());
        WindowMetric metric = result.get(0);
        assertEquals(3L, metric.eventCount);
        assertEquals(2L, metric.uniqueUsers);
        assertEquals(4_000L, metric.grossRevenueCents);
    }

    @Test
    void exercise06UnionsCompatibleSources() throws Exception {
        StreamExecutionEnvironment env = environment(RuntimeExecutionMode.BATCH);
        List<Event> result = operators().unionSources(
                        env.fromData(event("e1", "u1", "view", "ap-east", "books", 1, 1, 1_000)),
                        env.fromData(event("e2", "u2", "cart", "eu-west", "sports", 1, 1, 2_000)))
                .executeAndCollect(10);
        assertEquals(2, result.size());
        assertTrue(result.stream().anyMatch(event -> "e1".equals(event.eventId)));
        assertTrue(result.stream().anyMatch(event -> "e2".equals(event.eventId)));
    }

    private static Event event(
            String eventId,
            String userId,
            String eventType,
            String region,
            String category,
            long priceCents,
            int quantity,
            long eventTimeMillis) {
        Event event = new Event();
        event.schemaVersion = 1;
        event.eventId = eventId;
        event.userId = userId;
        event.eventType = eventType;
        event.productId = "product-" + eventId;
        event.category = category;
        event.priceCents = priceCents;
        event.quantity = quantity;
        event.eventTime = "2026-01-01T00:00:00.000Z";
        event.ingestTime = "2026-01-01T00:00:01.000Z";
        event.region = region;
        event.eventTimeMillis = eventTimeMillis;
        event.ingestTimeMillis = eventTimeMillis + 1_000;
        return event;
    }

    private static String json(
            String eventId, String eventType, long priceCents, int quantity) {
        return """
                {"schema_version":1,"event_id":"%s","user_id":"user-%s",
                 "event_type":"%s","product_id":"product-%s","category":"books",
                 "price_cents":%d,"quantity":%d,
                 "event_time":"2026-01-01T00:01:00.000Z",
                 "ingest_time":"2026-01-01T00:01:01.000Z","region":"ap-east"}
                """.formatted(eventId, eventId, eventType, eventId, priceCents, quantity);
    }
}
