package com.example.pipeline.exercises;

import com.example.pipeline.Event;
import com.example.pipeline.WindowMetric;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * TODO implementations for Lab 15.
 *
 * <p>Complete one method at a time and run {@code make flink-operator-check}.
 * Do not copy or import {@link FlinkOperatorSolutions} until the answer stage.
 */
public final class FlinkOperatorExercises implements FlinkOperators {
    @Override
    public DataStream<Event> parseValid(DataStream<String> rawLines) {
        throw new UnsupportedOperationException(
                "TODO 1: flatMap raw JSON through EventParser and emit only valid events");
    }

    @Override
    public DataStream<Event> purchases(DataStream<Event> events) {
        throw new UnsupportedOperationException(
                "TODO 2: filter purchase events without collecting to the client");
    }

    @Override
    public DataStream<Tuple2<String, Long>> runningRevenueByRegion(
            DataStream<Event> purchases) {
        throw new UnsupportedOperationException(
                "TODO 3: map to (region,revenue), keyBy region, then reduce");
    }

    @Override
    public DataStream<Event> firstSeenByEventId(DataStream<Event> events) {
        throw new UnsupportedOperationException(
                "TODO 4: keyBy eventId and use keyed state for first-seen dedup");
    }

    @Override
    public DataStream<WindowMetric> fiveMinuteMetrics(DataStream<Event> events) {
        throw new UnsupportedOperationException(
                "TODO 5: timestamps/watermarks + keyBy + event-time window + aggregate");
    }

    @Override
    public DataStream<Event> unionSources(
            DataStream<Event> left, DataStream<Event> right) {
        throw new UnsupportedOperationException(
                "TODO 6: union two compatible event streams");
    }
}
