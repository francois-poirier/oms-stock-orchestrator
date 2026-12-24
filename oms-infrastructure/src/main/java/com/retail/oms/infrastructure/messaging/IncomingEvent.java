package com.retail.oms.infrastructure.messaging;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

/** A validated event envelope with typed access to its payload. */
record IncomingEvent(EventMetadata metadata, JsonNode payload) {
    private static final int SUPPORTED_VERSION = 1;

    static IncomingEvent parse(JsonMapper json, String message) {
        JsonNode root;
        try {
            root = json.readTree(message);
        } catch (JacksonException e) {
            throw new InvalidEventException("event is not valid JSON", e);
        }
        UUID eventId = uuid(text(root, "eventId"), "eventId");
        String type = text(root, "eventType");
        if (number(root, "eventVersion") != SUPPORTED_VERSION) {
            throw new InvalidEventException("unsupported version of event " + type, null);
        }
        JsonNode payload = root.get("payload");
        if (payload == null || !payload.isObject()) {
            throw new InvalidEventException("missing payload", null);
        }
        String correlationId = optionalText(root, "correlationId");
        return new IncomingEvent(new EventMetadata(eventId, type,
                correlationId == null ? eventId.toString() : correlationId), payload);
    }

    String type() {
        return metadata.eventType();
    }

    String text(String field) {
        return text(payload, field);
    }

    @Nullable String optionalText(String field) {
        return optionalText(payload, field);
    }

    @Nullable UUID optionalUuid(String field) {
        String value = optionalText(payload, field);
        return value == null ? null : uuid(value, field);
    }

    long number(String field) {
        return number(payload, field);
    }

    @Nullable Long optionalNumber(String field) {
        return isAbsent(payload.get(field)) ? null : number(field);
    }

    boolean flag(String field) {
        JsonNode node = payload.get(field);
        if (isAbsent(node)) {
            return false;
        }
        if (!node.isBoolean()) {
            throw new InvalidEventException(field + " must be a boolean", null);
        }
        return node.booleanValue();
    }

    Sku sku() {
        return new Sku(text("sku"));
    }

    CenterId centerId() {
        return new CenterId(text("centerId"));
    }

    Quantity quantity() {
        return new Quantity(number("quantity"));
    }

    private static boolean isAbsent(@Nullable JsonNode node) {
        return node == null || node.isNull();
    }

    private static @Nullable String optionalText(JsonNode parent, String field) {
        return isAbsent(parent.get(field)) ? null : text(parent, field);
    }

    private static String text(JsonNode parent, String field) {
        JsonNode node = parent.get(field);
        if (node == null || !node.isString() || node.stringValue().isBlank()) {
            throw new InvalidEventException(field + " is required", null);
        }
        return node.stringValue();
    }

    private static long number(JsonNode parent, String field) {
        JsonNode node = parent.get(field);
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new InvalidEventException(field + " must be an integer", null);
        }
        return node.longValue();
    }

    private static UUID uuid(String value, String field) {
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            throw new InvalidEventException(field + " must be a UUID", e);
        }
    }
}
