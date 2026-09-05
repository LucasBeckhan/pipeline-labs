package com.example.pipeline;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Keeps the first observed record for each event_id.
 *
 * <p>The generated duplicates differ only in ingest_time, so first-observed and
 * latest-ingest produce identical business metrics. Streaming TTL uses processing
 * time and bounds state; an event replayed after the TTL is intentionally new.
 * In BATCH mode Flink groups the input by key and discards state when it moves to
 * the next key, so this job does not enable processing-time TTL in that mode.
 */
public final class DeduplicateFunction
        extends KeyedProcessFunction<String, Event, Event> {
    private static final long serialVersionUID = 1L;

    private final Duration ttl;
    private final boolean ttlEnabled;
    private transient ValueState<Boolean> seen;

    public DeduplicateFunction(Duration ttl, boolean ttlEnabled) {
        this.ttl = ttl;
        this.ttlEnabled = ttlEnabled;
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        ValueStateDescriptor<Boolean> descriptor =
                new ValueStateDescriptor<>("event-id-seen-v1", Boolean.class);
        if (ttlEnabled) {
            StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(ttl)
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .cleanupFullSnapshot()
                    .build();
            descriptor.enableTimeToLive(ttlConfig);
        }
        seen = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(Event event, Context context, Collector<Event> out)
            throws Exception {
        if (seen.value() == null) {
            seen.update(Boolean.TRUE);
            out.collect(event);
        }
    }
}
