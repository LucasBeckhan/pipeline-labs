package com.example.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.apache.flink.api.common.functions.MapFunction;

/** Serializes POJOs into one compact, snake_case JSON object per output line. */
public final class JsonMapFunction<T> implements MapFunction<T, String> {
    private static final long serialVersionUID = 1L;

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .build();

    @Override
    public String map(T value) throws Exception {
        return MAPPER.writeValueAsString(value);
    }
}
