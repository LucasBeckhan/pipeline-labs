package com.example.pipeline;

import org.apache.flink.api.java.functions.KeySelector;

/** Stable, explicitly typed key selector for deduplication state. */
public final class EventIdKeySelector implements KeySelector<Event, String> {
    private static final long serialVersionUID = 1L;

    @Override
    public String getKey(Event event) {
        return event.eventId;
    }
}
