package com.example.pipeline;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** A rejected source line plus deterministic reason codes. */
public class QuarantineRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    public String rawJson;
    public String source;
    public List<String> errors;

    public QuarantineRecord() {
        this.errors = new ArrayList<>();
    }

    public QuarantineRecord(String rawJson, String source, List<String> errors) {
        this.rawJson = rawJson;
        this.source = source;
        this.errors = new ArrayList<>(errors);
    }
}
