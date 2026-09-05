package com.example.pipeline;

import java.io.Serializable;
import java.util.Objects;

/** Key for the region/category metrics. */
public class MetricKey implements Serializable {
    private static final long serialVersionUID = 1L;

    public String region;
    public String category;

    public MetricKey() {
    }

    public MetricKey(String region, String category) {
        this.region = region;
        this.category = category;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof MetricKey that)) {
            return false;
        }
        return Objects.equals(region, that.region) && Objects.equals(category, that.category);
    }

    @Override
    public int hashCode() {
        return Objects.hash(region, category);
    }
}
