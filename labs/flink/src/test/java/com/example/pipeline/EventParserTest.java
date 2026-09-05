package com.example.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventParserTest {
    private static final String VALID = """
            {
              "schema_version": 1,
              "event_id": "evt-1",
              "user_id": "user-1",
              "event_type": "purchase",
              "product_id": "product-1",
              "category": "books",
              "price_cents": 1250,
              "quantity": 2,
              "event_time": "2026-01-01T00:04:59.123Z",
              "ingest_time": "2026-01-01T00:05:00.000+00:00",
              "region": "ap-east"
            }
            """;

    @Test
    void parsesCanonicalIntegerCentsAndTimestamps() {
        ParseResult result = EventParser.parse(VALID, "test");

        assertTrue(result.isValid());
        Event event = result.event();
        assertEquals("evt-1", event.eventId);
        assertEquals(1_250L, event.priceCents);
        assertEquals(2_500L, event.revenueCents());
        assertEquals(1_767_225_899_123L, event.eventTimeMillis);
    }

    @Test
    void rejectsFloatingPointPriceInsteadOfCoercingIt() {
        ParseResult result = EventParser.parse(
                VALID.replace("\"price_cents\": 1250", "\"price_cents\": 12.50"),
                "test");

        assertFalse(result.isValid());
        assertEquals(List.of("invalid_price_cents"), result.quarantine().errors);
    }

    @Test
    void emitsStableReasonsForMissingAndInvalidFields() {
        ParseResult result = EventParser.parse(
                "{\"schema_version\":2,\"event_id\":\"\",\"price_cents\":-1}",
                "test");

        assertFalse(result.isValid());
        assertEquals(
                List.of(
                        "missing_fields:category,event_time,event_type,ingest_time,"
                                + "product_id,quantity,region,user_id",
                        "unsupported_schema_version",
                        "invalid_event_id",
                        "invalid_user_id",
                        "invalid_product_id",
                        "invalid_event_type",
                        "invalid_category",
                        "invalid_region",
                        "invalid_price_cents",
                        "invalid_quantity",
                        "invalid_event_time",
                        "invalid_ingest_time"),
                result.quarantine().errors);
    }

    @Test
    void quarantinesMalformedJson() {
        ParseResult result = EventParser.parse("{oops", "kafka");

        assertFalse(result.isValid());
        assertEquals("kafka", result.quarantine().source);
        assertEquals(List.of("malformed_json"), result.quarantine().errors);
    }

    @Test
    void missingEnumFieldsAreQuarantinedInsteadOfThrowingNullPointerException()
            throws Exception {
        ObjectNode json = (ObjectNode) new ObjectMapper().readTree(VALID);
        json.remove(List.of("event_type", "category", "region"));

        ParseResult result = EventParser.parse(json.toString(), "test");

        assertFalse(result.isValid());
        assertEquals(
                List.of(
                        "missing_fields:category,event_type,region",
                        "invalid_event_type",
                        "invalid_category",
                        "invalid_region"),
                result.quarantine().errors);
    }
}
