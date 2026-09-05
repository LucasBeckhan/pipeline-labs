package com.example.pipeline;

import java.util.List;

/** Pure parser result used by both the Flink operator and unit tests. */
public final class ParseResult {
    private final Event event;
    private final QuarantineRecord quarantine;

    private ParseResult(Event event, QuarantineRecord quarantine) {
        this.event = event;
        this.quarantine = quarantine;
    }

    public static ParseResult valid(Event event) {
        return new ParseResult(event, null);
    }

    public static ParseResult invalid(String rawJson, String source, List<String> errors) {
        return new ParseResult(null, new QuarantineRecord(rawJson, source, errors));
    }

    public boolean isValid() {
        return event != null;
    }

    public Event event() {
        return event;
    }

    public QuarantineRecord quarantine() {
        return quarantine;
    }
}
