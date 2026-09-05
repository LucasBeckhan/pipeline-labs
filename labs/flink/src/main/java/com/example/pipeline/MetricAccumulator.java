package com.example.pipeline;

import java.io.Serializable;
import java.util.HashSet;
import java.util.Set;

/** Incremental state kept for one region/category/window. */
public class MetricAccumulator implements Serializable {
    private static final long serialVersionUID = 1L;

    public long eventCount;
    public long grossRevenueCents;
    public Set<String> users = new HashSet<>();

    public MetricAccumulator() {
    }

    public Set<String> users() {
        if (users == null) {
            users = new HashSet<>();
        }
        return users;
    }
}
