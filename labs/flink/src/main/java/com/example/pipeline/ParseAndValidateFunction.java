package com.example.pipeline;

import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Emits valid events on the main output and rejected records on a side output. */
public final class ParseAndValidateFunction extends ProcessFunction<String, Event> {
    private static final long serialVersionUID = 1L;

    public static final OutputTag<QuarantineRecord> QUARANTINE_TAG =
            new OutputTag<QuarantineRecord>("quarantine-records") {
                private static final long serialVersionUID = 1L;
            };

    private final String sourceName;

    public ParseAndValidateFunction(String sourceName) {
        this.sourceName = sourceName;
    }

    @Override
    public void processElement(String rawJson, Context context, Collector<Event> out) {
        ParseResult result = EventParser.parse(rawJson, sourceName);
        if (result.isValid()) {
            out.collect(result.event());
        } else {
            context.output(QUARANTINE_TAG, result.quarantine());
        }
    }
}
