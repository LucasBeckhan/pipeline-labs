package com.example.pipeline.exercises;

import com.example.pipeline.AddWindowMetadataFunction;
import com.example.pipeline.DeduplicateFunction;
import com.example.pipeline.Event;
import com.example.pipeline.EventIdKeySelector;
import com.example.pipeline.EventParser;
import com.example.pipeline.MetricAggregateFunction;
import com.example.pipeline.MetricKeySelector;
import com.example.pipeline.ParseResult;
import com.example.pipeline.WindowMetric;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.Collector;

import java.time.Duration;

/** Reference solutions for the Flink operator exercises in Lab 15. */
public final class FlinkOperatorSolutions implements FlinkOperators {
    @Override
    public DataStream<Event> parseValid(DataStream<String> rawLines) {
        return rawLines
                .flatMap(new ParseValidFunction())
                .returns(Event.class);
    }

    @Override
    public DataStream<Event> purchases(DataStream<Event> events) {
        return events.filter(event -> "purchase".equals(event.eventType));
    }

    @Override
    public DataStream<Tuple2<String, Long>> runningRevenueByRegion(
            DataStream<Event> purchases) {
        return purchases
                .map(event -> Tuple2.of(event.region, event.revenueCents()))
                .returns(Types.TUPLE(Types.STRING, Types.LONG))
                .keyBy(value -> value.f0)
                .reduce((left, right) -> Tuple2.of(
                        left.f0, Math.addExact(left.f1, right.f1)));
    }

    @Override
    public DataStream<Event> firstSeenByEventId(DataStream<Event> events) {
        return events
                .keyBy(new EventIdKeySelector())
                .process(new DeduplicateFunction(Duration.ofHours(1), false));
    }

    @Override
    public DataStream<WindowMetric> fiveMinuteMetrics(DataStream<Event> events) {
        SingleOutputStreamOperator<Event> timestamped = events
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ZERO)
                                .withTimestampAssigner(
                                        (event, previous) -> event.eventTimeMillis));
        return timestamped
                .keyBy(new MetricKeySelector())
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
                .aggregate(
                        new MetricAggregateFunction(),
                        new AddWindowMetadataFunction());
    }

    @Override
    public DataStream<Event> unionSources(
            DataStream<Event> left, DataStream<Event> right) {
        return left.union(right);
    }

    private static final class ParseValidFunction
            implements FlatMapFunction<String, Event> {
        private static final long serialVersionUID = 1L;

        @Override
        public void flatMap(String raw, Collector<Event> out) {
            ParseResult result = EventParser.parse(raw, "operator-drill");
            if (result.isValid()) {
                out.collect(result.event());
            }
        }
    }
}
