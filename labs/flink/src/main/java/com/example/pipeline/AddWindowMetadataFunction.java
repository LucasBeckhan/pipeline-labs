package com.example.pipeline;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;

/** Adds the key and UTC window bounds to an incremental aggregation result. */
public final class AddWindowMetadataFunction
        extends ProcessWindowFunction<
                MetricAccumulator, WindowMetric, MetricKey, TimeWindow> {
    private static final long serialVersionUID = 1L;

    private static final DateTimeFormatter UTC_MILLIS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                    .withZone(ZoneOffset.UTC);

    @Override
    public void process(
            MetricKey key,
            Context context,
            Iterable<MetricAccumulator> input,
            Collector<WindowMetric> out) {
        Iterator<MetricAccumulator> iterator = input.iterator();
        if (!iterator.hasNext()) {
            return;
        }
        MetricAccumulator aggregate = iterator.next();
        WindowMetric metric = new WindowMetric();
        metric.windowStart = UTC_MILLIS.format(
                Instant.ofEpochMilli(context.window().getStart()));
        metric.windowEnd = UTC_MILLIS.format(
                Instant.ofEpochMilli(context.window().getEnd()));
        metric.region = key.region;
        metric.category = key.category;
        metric.eventCount = aggregate.eventCount;
        metric.uniqueUsers = aggregate.users().size();
        metric.grossRevenueCents = aggregate.grossRevenueCents;
        out.collect(metric);
    }
}
