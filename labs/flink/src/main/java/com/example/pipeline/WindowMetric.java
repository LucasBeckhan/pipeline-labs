package com.example.pipeline;

import java.io.Serializable;

/** Final five-minute metric written as canonical JSON Lines. */
public class WindowMetric implements Serializable {
    private static final long serialVersionUID = 1L;

    public String windowStart;
    public String windowEnd;
    public String region;
    public String category;
    public long eventCount;
    public long uniqueUsers;
    public long grossRevenueCents;

    public WindowMetric() {
    }
}
