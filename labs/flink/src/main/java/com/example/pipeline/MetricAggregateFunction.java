package com.example.pipeline;

import org.apache.flink.api.common.functions.AggregateFunction;

/** Incrementally computes count, exact distinct users, and purchase revenue. */
public final class MetricAggregateFunction
        implements AggregateFunction<Event, MetricAccumulator, MetricAccumulator> {
    private static final long serialVersionUID = 1L;

    @Override
    public MetricAccumulator createAccumulator() {
        return new MetricAccumulator();
    }

    @Override
    public MetricAccumulator add(Event event, MetricAccumulator accumulator) {
        accumulator.eventCount = Math.addExact(accumulator.eventCount, 1L);
        accumulator.users().add(event.userId);
        accumulator.grossRevenueCents = Math.addExact(
                accumulator.grossRevenueCents, event.revenueCents());
        return accumulator;
    }

    @Override
    public MetricAccumulator getResult(MetricAccumulator accumulator) {
        return accumulator;
    }

    @Override
    public MetricAccumulator merge(MetricAccumulator left, MetricAccumulator right) {
        left.eventCount = Math.addExact(left.eventCount, right.eventCount);
        left.grossRevenueCents =
                Math.addExact(left.grossRevenueCents, right.grossRevenueCents);
        left.users().addAll(right.users());
        return left;
    }
}
