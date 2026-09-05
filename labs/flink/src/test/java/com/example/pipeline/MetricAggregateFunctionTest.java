package com.example.pipeline;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MetricAggregateFunctionTest {
    private final MetricAggregateFunction aggregate = new MetricAggregateFunction();

    @Test
    void computesExactUsersAndPurchaseOnlyRevenue() {
        MetricAccumulator accumulator = aggregate.createAccumulator();
        aggregate.add(event("user-a", "view", 2_000, 1), accumulator);
        aggregate.add(event("user-a", "purchase", 1_250, 2), accumulator);
        aggregate.add(event("user-b", "purchase", 500, 3), accumulator);

        MetricAccumulator result = aggregate.getResult(accumulator);
        assertEquals(3L, result.eventCount);
        assertEquals(2, result.users().size());
        assertEquals(4_000L, result.grossRevenueCents);
    }

    @Test
    void mergesPartialAccumulators() {
        MetricAccumulator left = aggregate.add(
                event("user-a", "purchase", 100, 2),
                aggregate.createAccumulator());
        MetricAccumulator right = aggregate.add(
                event("user-b", "cart", 999, 4),
                aggregate.createAccumulator());

        MetricAccumulator merged = aggregate.merge(left, right);
        assertEquals(2L, merged.eventCount);
        assertEquals(2, merged.users().size());
        assertEquals(200L, merged.grossRevenueCents);
    }

    private static Event event(
            String userId, String eventType, long priceCents, int quantity) {
        Event event = new Event();
        event.userId = userId;
        event.eventType = eventType;
        event.priceCents = priceCents;
        event.quantity = quantity;
        return event;
    }
}
