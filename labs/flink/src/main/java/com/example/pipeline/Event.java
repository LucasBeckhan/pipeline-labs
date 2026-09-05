package com.example.pipeline;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.io.Serializable;

/** Canonical event carried by the pipeline after parsing and validation. */
public class Event implements Serializable {
    private static final long serialVersionUID = 1L;

    public int schemaVersion;
    public String eventId;
    public String userId;
    public String eventType;
    public String productId;
    public String category;
    public long priceCents;
    public int quantity;
    public String eventTime;
    public String ingestTime;
    public String region;

    /** Parsed timestamps avoid reparsing on every event-time/state operation. */
    @JsonIgnore public long eventTimeMillis;
    @JsonIgnore public long ingestTimeMillis;

    public Event() {
        // Required by Flink's POJO serializer.
    }

    public long revenueCents() {
        return "purchase".equals(eventType)
                ? Math.multiplyExact(priceCents, (long) quantity)
                : 0L;
    }
}
