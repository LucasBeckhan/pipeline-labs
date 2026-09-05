package com.example.pipeline;

import org.apache.flink.api.java.functions.KeySelector;

/** Named selector avoids an opaque lambda in the savepoint topology. */
public final class MetricKeySelector implements KeySelector<Event, MetricKey> {
    private static final long serialVersionUID = 1L;

    @Override
    public MetricKey getKey(Event event) {
        return new MetricKey(event.region, event.category);
    }
}
