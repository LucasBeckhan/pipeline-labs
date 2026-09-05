package com.example.pipeline.exercises;

import com.example.pipeline.Event;
import com.example.pipeline.WindowMetric;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;

/** Operator contract shared by the Lab 15 exercises and reference solutions. */
public interface FlinkOperators {
    DataStream<Event> parseValid(DataStream<String> rawLines);

    DataStream<Event> purchases(DataStream<Event> events);

    DataStream<Tuple2<String, Long>> runningRevenueByRegion(
            DataStream<Event> purchases);

    DataStream<Event> firstSeenByEventId(DataStream<Event> events);

    DataStream<WindowMetric> fiveMinuteMetrics(DataStream<Event> events);

    DataStream<Event> unionSources(DataStream<Event> left, DataStream<Event> right);
}
