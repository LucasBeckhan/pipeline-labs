package com.example.pipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * Dependency-light validation at the edge of the Flink graph.
 *
 * <p>Reason ordering intentionally matches the Python oracle in common/event_model.py.
 */
public final class EventParser {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final List<String> REQUIRED_FIELDS = Arrays.asList(
            "category",
            "event_id",
            "event_time",
            "event_type",
            "ingest_time",
            "price_cents",
            "product_id",
            "quantity",
            "region",
            "schema_version",
            "user_id");

    private static final Set<String> VALID_EVENT_TYPES =
            Set.of("view", "cart", "purchase");
    private static final Set<String> VALID_CATEGORIES =
            Set.of("books", "electronics", "fashion", "sports");
    private static final Set<String> VALID_REGIONS =
            Set.of("ap-east", "ap-south", "eu-west", "us-east");

    private EventParser() {
    }

    public static ParseResult parse(String rawJson, String source) {
        final JsonNode root;
        try {
            root = MAPPER.readTree(rawJson);
        } catch (Exception ignored) {
            return ParseResult.invalid(rawJson, source, List.of("malformed_json"));
        }

        if (root == null || !root.isObject()) {
            return ParseResult.invalid(rawJson, source, List.of("not_json_object"));
        }

        List<String> errors = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        for (String field : REQUIRED_FIELDS) {
            if (!root.has(field)) {
                missing.add(field);
            }
        }
        if (!missing.isEmpty()) {
            errors.add("missing_fields:" + String.join(",", missing));
        }

        JsonNode schemaVersion = root.get("schema_version");
        if (!isInt(schemaVersion) || schemaVersion.intValue() != 1) {
            errors.add("unsupported_schema_version");
        }

        String eventId = text(root, "event_id");
        String userId = text(root, "user_id");
        String productId = text(root, "product_id");
        if (isBlank(eventId)) {
            errors.add("invalid_event_id");
        }
        if (isBlank(userId)) {
            errors.add("invalid_user_id");
        }
        if (isBlank(productId)) {
            errors.add("invalid_product_id");
        }

        String eventType = text(root, "event_type");
        String category = text(root, "category");
        String region = text(root, "region");
        if (eventType == null || !VALID_EVENT_TYPES.contains(eventType)) {
            errors.add("invalid_event_type");
        }
        if (category == null || !VALID_CATEGORIES.contains(category)) {
            errors.add("invalid_category");
        }
        if (region == null || !VALID_REGIONS.contains(region)) {
            errors.add("invalid_region");
        }

        JsonNode priceCents = root.get("price_cents");
        if (!isLong(priceCents) || priceCents.longValue() < 0) {
            errors.add("invalid_price_cents");
        }
        JsonNode quantity = root.get("quantity");
        if (!isInt(quantity) || quantity.intValue() <= 0) {
            errors.add("invalid_quantity");
        }

        String eventTime = text(root, "event_time");
        String ingestTime = text(root, "ingest_time");
        Long eventTimeMillis = parseTimestamp(eventTime);
        Long ingestTimeMillis = parseTimestamp(ingestTime);
        if (eventTimeMillis == null) {
            errors.add("invalid_event_time");
        }
        if (ingestTimeMillis == null) {
            errors.add("invalid_ingest_time");
        }

        if (!errors.isEmpty()) {
            return ParseResult.invalid(rawJson, source, errors);
        }

        Event event = new Event();
        event.schemaVersion = schemaVersion.intValue();
        event.eventId = eventId;
        event.userId = userId;
        event.eventType = eventType;
        event.productId = productId;
        event.category = category;
        event.priceCents = priceCents.longValue();
        event.quantity = quantity.intValue();
        event.eventTime = eventTime;
        event.ingestTime = ingestTime;
        event.region = region;
        event.eventTimeMillis = eventTimeMillis;
        event.ingestTimeMillis = ingestTimeMillis;
        return ParseResult.valid(event);
    }

    private static String text(JsonNode root, String field) {
        JsonNode value = root.get(field);
        return value != null && value.isTextual() ? value.textValue() : null;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static boolean isInt(JsonNode value) {
        return value != null && value.isIntegralNumber() && value.canConvertToInt();
    }

    private static boolean isLong(JsonNode value) {
        return value != null && value.isIntegralNumber() && value.canConvertToLong();
    }

    private static Long parseTimestamp(String value) {
        if (isBlank(value)) {
            return null;
        }
        try {
            return OffsetDateTime.parse(value, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                    .toInstant()
                    .toEpochMilli();
        } catch (DateTimeParseException | ArithmeticException ignored) {
            return null;
        }
    }
}
